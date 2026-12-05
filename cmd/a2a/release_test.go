package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/release"
)

func TestDeployPrebuiltOnlyTouchesExplicitSandbox(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		t.Run(fmt.Sprint(corrupt), func(t *testing.T) {
			root := t.TempDir()
			manifest := release.Manifest{SchemaVersion: 1, Version: "sandbox-v1", Commit: "test", BuiltAt: "test"}
			marker := filepath.Join(root, "calls")
			body := []byte(fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = version ]; then\n echo '{\"version\":\"sandbox-v1\",\"os\":\"%s\",\"arch\":\"%s\"}'\nelse\n printf '%%s\\n' \"$@\" >> '%s'\n echo '{\"converged\":true,\"desired_release\":{\"version\":\"sandbox-v1\"}}'\nfi\n", runtime.GOOS, runtime.GOARCH, marker))
			for _, platform := range []string{"linux-amd64", "darwin-arm64"} {
				osName, arch, _ := strings.Cut(platform, "-")
				for _, name := range []string{"a2a", "a2a-guardian"} {
					path := filepath.Join(root, "source", manifest.Version, platform, name)
					if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, body, 0755); err != nil {
						t.Fatal(err)
					}
					manifest.Artifacts = append(manifest.Artifacts, release.Artifact{OS: osName, Arch: arch, Name: name, Path: platform + "/" + name, Size: int64(len(body)), SHA256: fmt.Sprintf("%x", sha256.Sum256(body))})
				}
			}
			if err := release.WriteManifest(filepath.Join(root, "source", manifest.Version, "manifest.json"), manifest); err != nil {
				t.Fatal(err)
			}
			if corrupt {
				if err := os.WriteFile(filepath.Join(root, "source", manifest.Version, "linux-amd64", "a2a"), []byte("corrupt"), 0755); err != nil {
					t.Fatal(err)
				}
			}
			command := exec.Command("bash", "../../scripts/deploy.sh", "--version", manifest.Version, "--root", filepath.Join(root, "hub"), "--releases", filepath.Join(root, "source"), "--link", filepath.Join(root, "cli"), "--wait", "--timeout", "5", "--force")
			output, err := command.CombinedOutput()
			if corrupt {
				if err == nil {
					t.Fatal("corrupt deployment accepted", string(output))
				}
				if _, err := os.Lstat(filepath.Join(root, "cli")); !os.IsNotExist(err) {
					t.Fatal("validation changed current")
				}
				return
			}
			if err != nil {
				t.Fatal(err, string(output))
			}
			data, err := os.ReadFile(marker)
			if err != nil || !strings.Contains(string(data), "fleet\nupgrade\n--version\nsandbox-v1\n") || !strings.Contains(string(data), "--hub\n--force\n") || !strings.Contains(string(data), "fleet\nstatus\n") {
				t.Fatal(string(data), err)
			}
			if link, _ := os.Readlink(filepath.Join(root, "hub", "bin", "current")); link != "a2a-sandbox-v1" {
				t.Fatal(link)
			}
			if _, err := os.Lstat(filepath.Join(root, "hub", "bin", "last_good")); !os.IsNotExist(err) {
				t.Fatal("deploy wrote last_good")
			}
		})
	}
}
