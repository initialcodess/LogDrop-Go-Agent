package core

import (
	"math/rand/v2"
	"strings"
	"testing"
)

// maskLogPlain is the rules applied the plain way, every pattern over the whole text: MaskLog must equal it.
func maskLogPlain(text string) string {
	for _, rule := range logRules {
		text = rule.pattern.ReplaceAllString(text, rule.replacement)
	}
	return text
}

var maskFragments = []string{
	"ali.veli@example.com", "a@b", "x@y.z", "@", "v5@v5.2.1/", "go.opentelemetry.io/otel/sdk@v1.47.0/trace",
	"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjMifQ.c2ln", "eyJ", "Bearer ", "bAsIc ", "abcdefgh12", "Authorization: ",
	"password=", "PASSWD:", "secret = ", "toKen", "to\u212Aen=", "\u017Fecret:", "api_key=", "API-KEY: ", "apikey=",
	"\"token\": \"", "'", "&", "}", ",", "4111 1111 1111 1111", "5500-0000-0000-0004", "4111111111111111", "12/29",
	"+90 532 123 45 67", "0532 123 45 67", "532 123 45 67", "905321234567", "10.20.30.40", "10.20.30.40:8080",
	"1.2.3", "999.1.1.1.1", "0x761aa0a0c3d0", ":425 +0x20", " ", "  ", "\t", "\n", "\n\t", "-", ".", ":", "=", "9",
	"12345", "é", "\xff", "word", "_", "+", "/",
}

func randomLogText(r *rand.Rand, parts int) string {
	var b strings.Builder
	for range parts {
		b.WriteString(maskFragments[r.IntN(len(maskFragments))])
	}
	return b.String()
}

func TestMaskLogEqualsPlainRules(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 50000 {
		text := randomLogText(r, 1+r.IntN(24))
		if got, want := MaskLog(text), maskLogPlain(text); got != want {
			t.Fatalf("case %d %q:\n got %q\nwant %q", i, text, got, want)
		}
	}
}

func TestMaskTruncateEqualsMaskThenTruncate(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for i := range 1000 {
		limit := []int{64, 1024, 8192, 16384}[r.IntN(4)]
		text := randomLogText(r, r.IntN(limit/4+400))
		if r.IntN(4) == 0 { // long secrets early: masking shrinks the text a lot
			text = strings.Repeat("token="+strings.Repeat("s", 900)+"\n", 1+r.IntN(30)) + text
		}
		if got, want := maskTruncate(text, limit), TruncateUTF8(maskLogPlain(valid(text)), limit); got != want {
			t.Fatalf("case %d (limit %d, %d bytes): differs", i, limit, len(text))
		}
	}
}
