// Package release defines the immutable, verified local release layout.
package release

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
)

type Artifact struct {
	OS     string `json:"os"`
	Arch   string `json:"arch"`
	Name   string `json:"name"`
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type Manifest struct {
	SchemaVersion int        `json:"schema_version"`
	Version       string     `json:"version"`
	Commit        string     `json:"commit"`
	BuiltAt       string     `json:"built_at"`
	Artifacts     []Artifact `json:"artifacts"`
}

var versionPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

func ValidVersion(value string) bool { return versionPattern.MatchString(value) }

func SanitizeRelPath(path string) (string, error) {
	switch path {
	case "manifest.json", "linux-amd64/a2a", "linux-amd64/a2a-guardian", "darwin-arm64/a2a", "darwin-arm64/a2a-guardian":
		return path, nil
	}
	return "", errors.New("invalid release path")
}

func (manifest Manifest) Validate() error {
	if manifest.SchemaVersion != 1 || !ValidVersion(manifest.Version) || len(manifest.Artifacts) == 0 {
		return errors.New("invalid release manifest identity or schema")
	}
	seen := make(map[string]bool)
	for _, artifact := range manifest.Artifacts {
		path, err := SanitizeRelPath(artifact.Path)
		digest, decodeErr := hex.DecodeString(artifact.SHA256)
		if err != nil || path != artifact.OS+"-"+artifact.Arch+"/"+artifact.Name || seen[path] || artifact.Size <= 0 || decodeErr != nil || len(digest) != sha256.Size {
			return fmt.Errorf("invalid artifact %q", artifact.Path)
		}
		seen[path] = true
	}
	return nil
}

func LoadManifest(path string) (Manifest, error) {
	var manifest Manifest
	file, err := os.Open(path)
	if err != nil {
		return manifest, err
	}
	defer file.Close()
	decoder := json.NewDecoder(io.LimitReader(file, 1024*1024))
	if err := decoder.Decode(&manifest); err != nil {
		return manifest, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return manifest, errors.New("trailing manifest data")
	}
	return manifest, manifest.Validate()
}

func WriteManifest(path string, manifest Manifest) error {
	if err := manifest.Validate(); err != nil {
		return err
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	return WriteAtomic(path, append(data, '\n'), 0644)
}

func VerifyFile(path string, size int64, digest string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || size < 0 || info.Size() != size {
		return errors.New("artifact size mismatch")
	}
	hash := sha256.New()
	n, err := io.Copy(hash, file)
	if err != nil {
		return err
	}
	expected, err := hex.DecodeString(digest)
	if err != nil || len(expected) != sha256.Size || n != size || hex.EncodeToString(hash.Sum(nil)) != hex.EncodeToString(expected) {
		return errors.New("artifact SHA-256 mismatch")
	}
	return nil
}

func (manifest Manifest) FindArtifact(osName, arch, name string) (Artifact, error) {
	for _, artifact := range manifest.Artifacts {
		if artifact.OS == osName && artifact.Arch == arch && artifact.Name == name {
			return artifact, nil
		}
	}
	return Artifact{}, fmt.Errorf("artifact not found: %s/%s/%s", osName, arch, name)
}

func WriteAtomic(path string, data []byte, mode os.FileMode) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".atomic-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err = file.Chmod(mode); err == nil {
		_, err = file.Write(data)
	}
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(file.Name(), path); err != nil {
		return err
	}
	return SyncDir(filepath.Dir(path))
}

func SyncDir(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}

func ReplaceLink(path, target string) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".link-*")
	if err != nil {
		return err
	}
	name := file.Name()
	file.Close()
	if err := os.Remove(name); err != nil {
		return err
	}
	defer os.Remove(name)
	if err := os.Symlink(target, name); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	return SyncDir(filepath.Dir(path))
}
