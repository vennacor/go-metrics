package metrics

import (
	"strings"
	"testing"
)

func TestCleansLabelValues(t *testing.T) {
	long := strings.Repeat("😀", 200)
	for _, test := range []struct{ name, value, want string }{
		{"plain", "mail", "mail"},
		{"empty", "", ""},
		{"valid", "é😀\x00", "é😀\x00"},
		{"valid replacement character", "a\uFFFDb", "a\uFFFDb"},
		{"cut short at the end", "a\xE2\x82", "a?"},
		{"cut short in the middle", "\xE2\x82b", "?b"},
		{"cut short twice", "\xE2\x82\xE2\x82", "??"},
		{"four bytes cut short", "\xF0\x9F\x98", "?"},
		{"overlong", "\xC0\xAF", "??"},
		{"surrogate", "\xED\xA0\x80", "???"},
		{"too large", "\xF5\x80", "??"},
		{"continuation bytes", "\x80\x80a", "??a"},
		{"200 code points", long, long},
		{"201 code points", long + "a", long},
		{"cut after replacing", strings.Repeat("\xFF", 201), strings.Repeat("?", 200)},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := clean(test.value); got != test.want {
				t.Errorf("clean(%q) = %q, want %q", test.value, got, test.want)
			}
		})
	}
}
