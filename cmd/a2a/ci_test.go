package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCIRejectsWebhookAndAppSecretLiterals(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "scripts", "ci.sh"))
	if err != nil {
		t.Fatal(err)
	}
	_, section, found := strings.Cut(string(data), `echo "[CI 3/5] Secret & runtime hygiene check"`)
	if !found {
		t.Fatal("missing hygiene gate")
	}
	_, section, found = strings.Cut(section, "python3 - <<'PY'\n")
	if !found {
		t.Fatal("missing hygiene scanner")
	}
	scanner, _, found := strings.Cut(section, "\nPY")
	if !found {
		t.Fatal("missing scanner end")
	}
	secretName := "A2A_" + "FEISHU_APP_SECRET"
	for _, test := range []struct {
		name, content string
		reject        bool
	}{
		{"webhook", "https://open.feishu.cn" + "/open-apis/bot/v2/" + "hook/" + "synthetic-webhook-id", true},
		{"shell_secret", secretName + "=synthetic_secret_value", true},
		{"json_secret", `"` + secretName + `": "synthetic_secret_value"`, true},
		{"env_reference", secretName + "=${PRIVATE_SECRET}\n" + `os.Getenv("` + secretName + `")`, false},
		{"empty_secret", secretName + `=""`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			directory := t.TempDir()
			if output, err := exec.Command("git", "-C", directory, "init", "-q").CombinedOutput(); err != nil {
				t.Fatal(err, string(output))
			}
			if err := os.WriteFile(filepath.Join(directory, "fixture.txt"), []byte(test.content), 0600); err != nil {
				t.Fatal(err)
			}
			for _, tracked := range []bool{false, true} {
				if tracked {
					if output, err := exec.Command("git", "-C", directory, "add", "fixture.txt").CombinedOutput(); err != nil {
						t.Fatal(err, string(output))
					}
				}
				command := exec.Command("python3", "-c", scanner)
				command.Dir = directory
				output, err := command.CombinedOutput()
				if (err != nil) != test.reject {
					t.Fatal("hygiene result", tracked, err, string(output))
				}
			}
		})
	}
}
