package release

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestManifestRoundTripAndVerification(t *testing.T) {
	root := t.TempDir()
	data := []byte("binary")
	artifact := Artifact{OS: "linux", Arch: "amd64", Name: "a2a", Path: "linux-amd64/a2a", Size: int64(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
	manifest := Manifest{SchemaVersion: 1, Version: "v1.2.3", Commit: "abc", BuiltAt: "2026-12-05T00:00:00Z", Artifacts: []Artifact{artifact}}
	path := filepath.Join(root, "manifest.json")
	if err := WriteManifest(path, manifest); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadManifest(path)
	if err != nil || loaded.Version != manifest.Version {
		t.Fatal(loaded, err)
	}
	found, err := loaded.FindArtifact("linux", "amd64", "a2a")
	if err != nil || found != artifact {
		t.Fatal(found, err)
	}
	if _, err := loaded.FindArtifact("darwin", "arm64", "a2a"); err == nil {
		t.Fatal("missing artifact accepted")
	}
	file := filepath.Join(root, "binary")
	if err := os.WriteFile(file, data, 0700); err != nil {
		t.Fatal(err)
	}
	if err := VerifyFile(file, artifact.Size, artifact.SHA256); err != nil {
		t.Fatal(err)
	}
	if VerifyFile(file, artifact.Size+1, artifact.SHA256) == nil || VerifyFile(file, artifact.Size, fmt.Sprintf("%064x", 0)) == nil {
		t.Fatal("corrupt artifact accepted")
	}
	manifest.Artifacts = append(manifest.Artifacts, artifact)
	if WriteManifest(path, manifest) == nil {
		t.Fatal("duplicate artifact accepted")
	}
	manifest.SchemaVersion = 2
	if WriteManifest(path, manifest) == nil {
		t.Fatal("unsupported schema accepted")
	}
}

func TestTraversalRejected(t *testing.T) {
	for _, path := range []string{"../manifest.json", "/manifest.json", "linux-amd64/../manifest.json", "linux-amd64//a2a", `linux-amd64\a2a`, "linux-amd64/a2a/", "%2e%2e/manifest.json", "./manifest.json", "windows-amd64/a2a", "linux-amd64/a2a\x00"} {
		if _, err := SanitizeRelPath(path); err == nil {
			t.Fatal(path)
		}
	}
	for _, path := range []string{"manifest.json", "linux-amd64/a2a", "darwin-arm64/a2a-guardian"} {
		if value, err := SanitizeRelPath(path); err != nil || value != path {
			t.Fatal(path, err)
		}
	}
	for _, value := range []string{"", "..", "../v1", ".hidden", "v1/a", "v1%20", "v1\n"} {
		if ValidVersion(value) {
			t.Fatal(value)
		}
	}
}

func TestPreflightAndStagePreserveLastGood(t *testing.T) {
	root := t.TempDir()
	data := []byte(fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' '{\"version\":\"new\",\"os\":\"%s\",\"arch\":\"%s\"}'\n", runtime.GOOS, runtime.GOARCH))
	source := filepath.Join(root, "source")
	if err := os.WriteFile(source, data, 0755); err != nil {
		t.Fatal(err)
	}
	artifact := Artifact{Size: int64(len(data)), SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), OS: runtime.GOOS, Arch: runtime.GOARCH}
	if err := ReplaceLink(filepath.Join(root, "last_good"), "old"); err != nil {
		t.Fatal(err)
	}
	if err := StageBinary(context.Background(), source, root, "new", artifact); err != nil {
		t.Fatal(err)
	}
	if link, _ := os.Readlink(filepath.Join(root, "current")); link != "a2a-new" {
		t.Fatal(link)
	}
	if link, _ := os.Readlink(filepath.Join(root, "last_good")); link != "old" {
		t.Fatal(link)
	}
	if Preflight(context.Background(), source, "wrong", runtime.GOOS, runtime.GOARCH) == nil {
		t.Fatal("mismatched identity accepted")
	}
}
