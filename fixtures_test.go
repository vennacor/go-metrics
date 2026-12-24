package metrics

import (
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestFixturesAreUnchanged(t *testing.T) {
	sums, err := os.ReadFile("testdata/SHA256SUMS")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(sums)), "\n")
	if len(lines) != 3 || lines[0] != "# vennacor/metrics-spec 51d6ea1b4b6837dc1316bfb884d3196aba1e73d2" {
		t.Fatalf("unexpected SHA256SUMS:\n%s", sums)
	}
	for _, line := range lines[1:] {
		want, name, _ := strings.Cut(line, "  ")
		content, err := os.ReadFile("testdata/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprintf("%x", sha256.Sum256(content)); got != want {
			t.Errorf("%s has changed", name)
		}
	}
}
