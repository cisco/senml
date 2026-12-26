package main

import (
	"io/ioutil"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestFormatFlags(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "senmlCat.exe")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}

	const input = `[{"n":"temperature","v":21}]`
	file := filepath.Join(t.TempDir(), "reading.json")
	if err := ioutil.WriteFile(file, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []string
		want string
		fail bool
	}{
		{"legacy file", []string{"-ijson", "-json", "-print", file}, input, false},
		{"no print", []string{"-of", "json", "-print=false", file}, "", false},
		{"default output", []string{"-if", "json"}, input, false},
		{"pipeline", []string{"-if", "json", "-of", "xml"}, `<senml n="temperature" v="21">`, false},
		{"legacy output", []string{"-if", "json", "-xml", "-print"}, `<senml n="temperature" v="21">`, false},
		{"legacy input", []string{"-ijson", "-of", "json"}, input, false},
		{"unsupported input", []string{"-if", "csv"}, "invalid -if", true},
		{"unsupported output", []string{"-of", "unknown"}, "invalid -of", true},
		{"conflict", []string{"-of", "xml", "-json"}, "cannot combine", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(binary, tc.args...)
			cmd.Stdin = strings.NewReader(input)
			var stderr strings.Builder
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			if tc.fail {
				if len(out) != 0 {
					t.Fatalf("unexpected output %q", out)
				}
				out = []byte(stderr.String())
			}
			if (err != nil) != tc.fail || !strings.Contains(string(out), tc.want) || (tc.want == "" && len(out) != 0) {
				t.Fatalf("got %q, %v; want %q, failure %v", out, err, tc.want, tc.fail)
			}
		})
	}
}
