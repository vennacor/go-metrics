package metrics

import (
	"encoding/json"
	"os"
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

func readFixture(t *testing.T, name string, into any) {
	t.Helper()
	text, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(text, into); err != nil {
		t.Fatal(err)
	}
}

func TestNumbers(t *testing.T) {
	var pairs [][2]any
	readFixture(t, "numbers.json", &pairs)
	if len(pairs) != 23 {
		t.Fatalf("the fixture has %d numbers", len(pairs))
	}
	pairs = append(pairs, [][2]any{
		{0.0, "0"}, {120.0, "120"}, {-0.05, "-0.05"}, {1234.5, "1234.5"}, {-1.25e-9, "-1.25e-9"},
	}...)
	for _, pair := range pairs {
		if got := number(pair[0].(float64)); got != pair[1] {
			t.Errorf("number(%v) = %q, want %q", pair[0], got, pair[1])
		}
	}
}

func TestLabelTextIsWrittenLikeTheFixture(t *testing.T) {
	var cases []struct {
		Name  string
		Steps []struct{ Labels any }
		Store map[string]json.RawMessage
	}
	readFixture(t, "layout/writes.json", &cases)
	for _, test := range cases {
		if test.Name != "counter_label_text" {
			continue
		}
		var stored map[string]any
		if err := json.Unmarshal(test.Store["{metrics:}:counter:app_texts_total"], &stored); err != nil {
			t.Fatal(err)
		}
		texts := 0
		for _, step := range test.Steps {
			if labels, ok := step.Labels.(map[string]any); ok {
				texts++
				member := jsonStrings([]string{labels["text"].(string)})
				if _, ok := stored[member]; !ok {
					t.Errorf("%s is not in the fixture", member)
				}
			}
		}
		if texts != 10 {
			t.Errorf("the case has %d texts", texts)
		}
		return
	}
	t.Fatal("the fixture has no such case")
}

func TestListsOfLabelValues(t *testing.T) {
	for _, test := range []struct {
		values []string
		want   string
	}{
		{nil, "[]"},
		{[]string{"a", ""}, `["a",""]`},
		{[]string{"ab", "c"}, `["ab","c"]`},
		{[]string{"a", "bc"}, `["a","bc"]`},
		{[]string{`a","b`}, `["a\",\"b"]`},
	} {
		if got := jsonStrings(test.values); got != test.want {
			t.Errorf("jsonStrings(%q) = %s, want %s", test.values, got, test.want)
		}
	}
}
