package hpack

import (
	"bytes"
	"encoding/hex"
	"testing"
)

func TestChromeIndexingPolicy(t *testing.T) {
	tests := []struct {
		name  string
		field HeaderField
		want  bool
	}{
		{"authority is the pseudo-header Chrome indexes", HeaderField{Name: ":authority", Value: "example.com"}, true},
		{"path", HeaderField{Name: ":path", Value: "/fingerprint-check"}, false},
		{"method", HeaderField{Name: ":method", Value: "PATCH"}, false},
		{"scheme", HeaderField{Name: ":scheme", Value: "https"}, false},
		{"regular header", HeaderField{Name: "user-agent", Value: "Mozilla/5.0"}, true},
		{"cookie", HeaderField{Name: "cookie", Value: "a=1"}, true},
		{"authorization", HeaderField{Name: "authorization", Value: "Bearer t"}, true},
		{"empty name", HeaderField{}, false},
	}
	for _, tt := range tests {
		if got := ChromeIndexingPolicy(tt.field); got != tt.want {
			t.Errorf("%s: ChromeIndexingPolicy(%q) = %v; want %v", tt.name, tt.field.Name, got, tt.want)
		}
	}
}

// encodeTwice writes the same two fields on one encoder twice, as a client
// sending two requests to one origin on one connection does, and returns the
// bytes of each round.
func encodeTwice(policy IndexingPolicy, fields ...HeaderField) [2][]byte {
	var buf bytes.Buffer
	e := NewEncoder(&buf)
	e.SetIndexingPolicy(policy)
	var rounds [2][]byte
	for i := range rounds {
		buf.Reset()
		for _, f := range fields {
			e.WriteField(f)
		}
		rounds[i] = append([]byte(nil), buf.Bytes()...)
	}
	return rounds
}

// TestEncoderChromeIndexingPolicyWire checks the representations the Chrome
// policy produces for a repeated request, against the bytes a Chrome 157
// capture shows: :path goes out as a literal without indexing every time
// (0x04, the static index of ":path"), while :authority is indexed once and
// referenced afterwards.
func TestEncoderChromeIndexingPolicyWire(t *testing.T) {
	authority := HeaderField{Name: ":authority", Value: "example.com"}
	path := HeaderField{Name: ":path", Value: "/fingerprint-check"}

	pathLiteral := append([]byte{0x04}, appendHpackString(nil, path.Value)...)
	authorityLiteral := append([]byte{0x41}, appendHpackString(nil, authority.Value)...)

	chrome := encodeTwice(ChromeIndexingPolicy, authority, path)
	wantFirst := append(append([]byte(nil), authorityLiteral...), pathLiteral...)
	// 0xbe indexes the one entry the policy added to the dynamic table.
	wantSecond := append([]byte{0xbe}, pathLiteral...)
	if !bytes.Equal(chrome[0], wantFirst) {
		t.Errorf("chrome policy, first request = %s; want %s", hex.EncodeToString(chrome[0]), hex.EncodeToString(wantFirst))
	}
	if !bytes.Equal(chrome[1], wantSecond) {
		t.Errorf("chrome policy, second request = %s; want %s", hex.EncodeToString(chrome[1]), hex.EncodeToString(wantSecond))
	}

	// The default policy indexes both, so the second request references the
	// dynamic table for the path too: 0xbf is :authority, pushed down by the
	// path entry added after it, and 0xbe is the path.
	def := encodeTwice(nil, authority, path)
	wantDefaultSecond := []byte{0xbf, 0xbe}
	if !bytes.Equal(def[1], wantDefaultSecond) {
		t.Errorf("default policy, second request = %s; want %s", hex.EncodeToString(def[1]), hex.EncodeToString(wantDefaultSecond))
	}
}

// TestEncoderIndexingPolicySensitive checks a policy cannot index a field the
// caller marked sensitive.
func TestEncoderIndexingPolicySensitive(t *testing.T) {
	field := HeaderField{Name: "authorization", Value: "Bearer t", Sensitive: true}
	rounds := encodeTwice(func(HeaderField) bool { return true }, field)
	if !bytes.Equal(rounds[0], rounds[1]) {
		t.Errorf("sensitive field encoded as %s then %s; want the same never-indexed literal twice",
			hex.EncodeToString(rounds[0]), hex.EncodeToString(rounds[1]))
	}
	if len(rounds[0]) == 0 || rounds[0][0]&0xf0 != 0x10 {
		t.Errorf("sensitive field = %s; want a never-indexed literal (0x1_ prefix)", hex.EncodeToString(rounds[0]))
	}
}
