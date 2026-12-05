package release

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/version"
)

func Preflight(ctx context.Context, path, target, osName, arch string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	data, err := exec.CommandContext(ctx, path, "version", "--json").Output()
	if err != nil {
		return err
	}
	var identity version.BuildInfo
	if json.Unmarshal(data, &identity) != nil || identity.Version != target || identity.OS != osName || identity.Arch != arch {
		return errors.New("candidate preflight identity mismatch")
	}
	return nil
}

// StageBinary installs a Hub candidate without changing last_good.
func StageBinary(ctx context.Context, source, directory, target string, artifact Artifact) error {
	if !ValidVersion(target) {
		return errors.New("invalid version")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return err
	}
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	file, err := os.CreateTemp(directory, ".stage-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, err = io.Copy(file, input)
	if err == nil {
		err = file.Chmod(0755)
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
	if err := VerifyFile(file.Name(), artifact.Size, artifact.SHA256); err != nil {
		return err
	}
	if err := Preflight(ctx, file.Name(), target, artifact.OS, artifact.Arch); err != nil {
		return err
	}
	name := "a2a-" + target
	if err := os.Rename(file.Name(), filepath.Join(directory, name)); err != nil {
		return err
	}
	return ReplaceLink(filepath.Join(directory, "current"), name)
}
