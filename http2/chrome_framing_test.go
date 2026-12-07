package http2

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"

	http "github.com/kernel/fhttp"
	"github.com/kernel/fhttp/http2/hpack"
)

// pathLiteral is the representation of a :path outside the static table, on
// the static name index of ":path" (4). prefix picks the representation:
// 0x04 is a literal without indexing (RFC 7541 §6.2.2), which Chrome repeats
// on every request, and 0x44 is a literal with incremental indexing (§6.2.1),
// which is sent once and referenced afterwards.
func pathLiteral(prefix byte, path string) []byte {
	b := []byte{prefix}
	b = append(b, 0x80|byte(hpack.HuffmanEncodeLength(path)))
	return hpack.AppendHuffmanString(b, path)
}

func TestTransportHPACKIndexingPolicy(t *testing.T) {
	const path = "/fingerprint-check"
	withoutIndexing := pathLiteral(0x04, path)
	incremental := pathLiteral(0x44, path)
	tests := []struct {
		name string
		// policy is what the transport is configured with.
		policy hpack.IndexingPolicy
		// want is the representation of :path expected on each of the two
		// requests, or nil for neither, meaning the path came back as an
		// index into the dynamic table.
		want [2][]byte
	}{
		{name: "default indexes the path", policy: nil, want: [2][]byte{incremental, nil}},
		{name: "chrome repeats the path", policy: hpack.ChromeIndexingPolicy, want: [2][]byte{withoutIndexing, withoutIndexing}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ct := newClientTester(t)
			ct.tr.HPACKIndexingPolicy = tt.policy
			ct.tr.PseudoHeaderOrder = []string{":method", ":authority", ":scheme", ":path"}
			ct.client = func() error {
				for i := 0; i < 2; i++ {
					req, err := http.NewRequest("GET", "https://dummy.tld"+path, nil)
					if err != nil {
						return err
					}
					res, err := ct.tr.RoundTrip(req)
					if err != nil {
						return fmt.Errorf("request %d: RoundTrip: %v", i+1, err)
					}
					res.Body.Close()
				}
				return nil
			}
			ct.server = func() error {
				ct.greet()
				var buf bytes.Buffer
				enc := hpack.NewEncoder(&buf)
				for i := 0; i < 2; {
					f, err := ct.fr.ReadFrame()
					if err != nil {
						return err
					}
					hf, ok := f.(*HeadersFrame)
					if !ok {
						continue
					}
					block := hf.HeaderBlockFragment()
					for _, repr := range [][]byte{withoutIndexing, incremental} {
						want := bytes.Equal(repr, tt.want[i])
						if got := bytes.Contains(block, repr); got != want {
							return fmt.Errorf("request %d header block %s: carries %s = %v; want %v",
								i+1, hex.EncodeToString(block), hex.EncodeToString(repr), got, want)
						}
					}
					i++
					buf.Reset()
					enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
					if err := ct.fr.WriteHeaders(HeadersFrameParam{
						StreamID:      hf.StreamID,
						BlockFragment: buf.Bytes(),
						EndStream:     true,
						EndHeaders:    true,
					}); err != nil {
						return err
					}
				}
				return nil
			}
			ct.run()
		})
	}
}

func TestTransportMaxDataFrameSize(t *testing.T) {
	// The peer allows a frame larger than Chrome ever writes, so the cap is
	// the only thing that can hold the payloads down.
	const peerMaxFrameSize = 65536
	const bodySize = 256 << 10
	tests := []struct {
		name             string
		maxDataFrameSize uint32
		wantLargest      int
	}{
		{name: "peer limit", maxDataFrameSize: 0, wantLargest: peerMaxFrameSize},
		{name: "chrome cap", maxDataFrameSize: 16375, wantLargest: 16375},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ct := newClientTester(t)
			ct.tr.MaxDataFrameSize = tt.maxDataFrameSize
			clientDone := make(chan struct{})
			ct.client = func() error {
				defer close(clientDone)
				defer ct.cc.(*net.TCPConn).CloseWrite()
				// The upload reads the peer's frame size limit once, when it
				// starts, so finish a request first: that response cannot
				// arrive before the SETTINGS frame ahead of it.
				for _, r := range []struct {
					method, path string
					body         io.Reader
				}{
					{"GET", "/warmup", nil},
					{"PUT", "/upload", strings.NewReader(strings.Repeat("x", bodySize))},
				} {
					req, err := http.NewRequest(r.method, "https://dummy.tld"+r.path, r.body)
					if err != nil {
						return err
					}
					res, err := ct.tr.RoundTrip(req)
					if err != nil {
						return fmt.Errorf("%s: RoundTrip: %v", r.path, err)
					}
					if _, err := io.Copy(io.Discard, res.Body); err != nil {
						res.Body.Close()
						return fmt.Errorf("%s: reading body: %v", r.path, err)
					}
					res.Body.Close()
				}
				return nil
			}
			ct.server = func() error {
				ct.greet(Setting{ID: SettingMaxFrameSize, Val: peerMaxFrameSize},
					Setting{ID: SettingInitialWindowSize, Val: 1 << 20})
				// Without a connection window this size the default 65,535
				// would cap the first DATA frame just below the peer's frame
				// limit, hiding what is being measured.
				if err := ct.fr.WriteWindowUpdate(0, 1<<20); err != nil {
					return err
				}
				var buf bytes.Buffer
				enc := hpack.NewEncoder(&buf)
				respond := func(streamID uint32) error {
					buf.Reset()
					enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
					return ct.fr.WriteHeaders(HeadersFrameParam{
						StreamID:      streamID,
						BlockFragment: buf.Bytes(),
						EndStream:     true,
						EndHeaders:    true,
					})
				}
				var received, largest int
				for {
					f, err := ct.fr.ReadFrame()
					if err != nil {
						select {
						case <-clientDone:
							return nil
						default:
							return err
						}
					}
					if hf, ok := f.(*HeadersFrame); ok && hf.StreamEnded() {
						// The warmup request, which carries no body.
						if err := respond(hf.StreamID); err != nil {
							return err
						}
						continue
					}
					df, ok := f.(*DataFrame)
					if !ok {
						continue
					}
					n := len(df.Data())
					if n > largest {
						largest = n
					}
					received += n
					if err := ct.fr.WriteWindowUpdate(0, uint32(n)); err != nil {
						return err
					}
					if err := ct.fr.WriteWindowUpdate(df.StreamID, uint32(n)); err != nil {
						return err
					}
					if received < bodySize {
						continue
					}
					if largest != tt.wantLargest {
						return fmt.Errorf("largest DATA payload = %d; want %d", largest, tt.wantLargest)
					}
					return respond(df.StreamID)
				}
			}
			ct.run()
		})
	}
}
