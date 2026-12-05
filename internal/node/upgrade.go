package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/release"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/version"
)

var ErrUpgradeRestart = errors.New("node upgrade restart")
var ErrDraining = errors.New("node is draining for upgrade")

type upgradeState struct {
	Request          model.UpgradeRequest `json:"request"`
	Phase            string               `json:"phase"`
	Error            string               `json:"error,omitempty"`
	FailedOperations map[string]string    `json:"failed_operations,omitempty"`
}

func (node *Node) saveUpgradeLocked(state upgradeState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if err := release.WriteAtomic(filepath.Join(node.Directory, "upgrade.json"), data, 0600); err != nil {
		return err
	}
	node.upgrade = state
	return nil
}

func (node *Node) recoverUpgrade() error {
	data, err := os.ReadFile(filepath.Join(node.Directory, "upgrade.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var state upgradeState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}
	if state.Request.Version == version.Version {
		// Retain attempting identity through probation so a later rollback can latch it.
		state.Phase, state.Error = "candidate", ""
	} else if state.Phase == "attempting" || state.Phase == "restarting" || state.Phase == "candidate" {
		state.Phase, state.Error = "failed", "guardian rolled back candidate "+state.Request.Version+"; running "+version.Version
		if state.FailedOperations == nil {
			state.FailedOperations = make(map[string]string)
		}
		state.FailedOperations[state.Request.OperationID] = state.Error
	}
	return node.saveUpgradeLocked(state)
}

func (node *Node) drainingLocked() bool {
	return node.upgrade.Phase == "draining" || node.upgrade.Phase == "attempting" || node.upgrade.Phase == "restarting"
}

func (node *Node) setConnected(connected bool) error {
	node.mu.Lock()
	defer node.mu.Unlock()
	if node.ReadyFile != "" {
		data, _ := json.Marshal(struct {
			PID       int    `json:"pid"`
			Version   string `json:"version"`
			Connected bool   `json:"connected"`
			UpdatedAt int64  `json:"updated_at"`
		}{os.Getpid(), version.Version, connected, time.Now().Unix()})
		if err := release.WriteAtomic(node.ReadyFile, data, 0600); err != nil {
			return err
		}
	}
	node.connected = connected
	return nil
}

func (node *Node) upgradeReport() model.UpgradeReport {
	node.mu.Lock()
	defer node.mu.Unlock()
	phase := node.upgrade.Phase
	if phase == "downloading" || phase == "attempting" || phase == "candidate" {
		phase = ""
	}
	return model.UpgradeReport{OperationID: node.upgrade.Request.OperationID, Version: node.upgrade.Request.Version, Phase: phase, Error: node.upgrade.Error}
}

func (node *Node) resumeUpgrade(ctx context.Context) {
	node.mu.Lock()
	state := node.upgrade
	node.mu.Unlock()
	if state.Phase != "" && state.Phase != "failed" && state.Phase != "candidate" {
		node.launchUpgrade(ctx, state.Request, true)
	}
}

func (node *Node) beginUpgrade(ctx context.Context, request model.UpgradeRequest) {
	node.launchUpgrade(ctx, request, false)
}

func (node *Node) launchUpgrade(ctx context.Context, request model.UpgradeRequest, resume bool) {
	node.mu.Lock()
	if node.BinDir == "" || request.Version == version.Version || node.upgradeBusy ||
		(!resume && node.drainingLocked()) ||
		node.upgrade.FailedOperations[request.OperationID] != "" || (!resume && request.OperationID == node.upgrade.Request.OperationID) {
		node.mu.Unlock()
		return
	}
	state := upgradeState{Request: request, Phase: "downloading", FailedOperations: node.upgrade.FailedOperations}
	if resume && node.drainingLocked() {
		state.Phase = "draining"
	}
	if err := node.saveUpgradeLocked(state); err != nil {
		node.mu.Unlock()
		node.fail(err)
		return
	}
	node.upgradeBusy = true
	node.upgradeWorkers.Add(1)
	node.mu.Unlock()
	go func() {
		defer node.upgradeWorkers.Done()
		err := node.performUpgrade(ctx, request)
		node.mu.Lock()
		node.upgradeBusy = false
		if err != nil && ctx.Err() == nil {
			state := node.upgrade
			state.Phase, state.Error = "failed", err.Error()
			if state.FailedOperations == nil {
				state.FailedOperations = make(map[string]string)
			}
			state.FailedOperations[request.OperationID] = state.Error
			if saveErr := node.saveUpgradeLocked(state); saveErr != nil {
				node.fail(saveErr)
			}
		}
		node.mu.Unlock()
		node.wake()
	}()
}

func (node *Node) download(ctx context.Context, request model.UpgradeRequest) (string, error) {
	identity := version.Info()
	ver, relative, ok := strings.Cut(request.Path, "/")
	if !ok || ver != request.Version || !release.ValidVersion(ver) || request.OperationID == "" || request.Size <= 0 ||
		request.OS != identity.OS || request.Arch != identity.Arch || relative != request.OS+"-"+request.Arch+"/a2a" {
		return "", errors.New("invalid upgrade artifact identity")
	}
	if _, err := release.SanitizeRelPath(relative); err != nil {
		return "", err
	}
	if err := os.MkdirAll(node.BinDir, 0700); err != nil {
		return "", err
	}
	target, err := filepath.Abs(filepath.Join(node.BinDir, "a2a-"+ver))
	if err != nil {
		return "", err
	}
	if release.VerifyFile(target, request.Size, request.SHA256) == nil {
		return target, release.Preflight(ctx, target, ver, request.OS, request.Arch)
	}
	partial := filepath.Join(node.BinDir, ".partial-"+ver)
	if info, err := os.Lstat(partial); err == nil && !info.Mode().IsRegular() {
		return "", errors.New("partial is not a regular file")
	}
	file, err := os.OpenFile(partial, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return "", err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return "", err
	}
	offset := info.Size()
	if offset > request.Size {
		if err := file.Truncate(0); err != nil {
			return "", err
		}
		offset = 0
	}
	if offset < request.Size {
		address, err := url.Parse(node.HubURL)
		if err != nil {
			return "", err
		}
		switch address.Scheme {
		case "wss":
			address.Scheme = "https"
		case "ws":
			address.Scheme = "http"
		default:
			return "", errors.New("invalid Hub URL")
		}
		address.Path, address.RawPath, address.RawQuery, address.Fragment = "/releases/"+request.Path, "", "", ""
		downloadCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
		req, err := http.NewRequestWithContext(downloadCtx, http.MethodGet, address.String(), nil)
		if err != nil {
			return "", err
		}
		req.Header.Set("Authorization", "Bearer "+node.Token)
		if offset > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
		}
		response, err := node.Client.Do(req)
		if err != nil {
			return "", err
		}
		defer response.Body.Close()
		switch response.StatusCode {
		case http.StatusOK:
			offset = 0
			if err := file.Truncate(0); err != nil {
				return "", err
			}
		case http.StatusPartialContent:
			want := fmt.Sprintf("bytes %d-%d/%d", offset, request.Size-1, request.Size)
			if response.Header.Get("Content-Range") != want {
				return "", errors.New("invalid download Content-Range")
			}
		default:
			return "", fmt.Errorf("release download HTTP %d", response.StatusCode)
		}
		if _, err := file.Seek(offset, io.SeekStart); err != nil {
			return "", err
		}
		_, copyErr := io.Copy(file, io.LimitReader(response.Body, request.Size-offset+1))
		if err := file.Sync(); err != nil {
			return "", err
		}
		if copyErr != nil {
			return "", copyErr
		}
	}
	if err := release.VerifyFile(partial, request.Size, request.SHA256); err != nil {
		os.Remove(partial)
		return "", err
	}
	if err := file.Chmod(0755); err != nil {
		return "", err
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(partial, target); err != nil {
		return "", err
	}
	if err := syncDir(node.BinDir); err != nil {
		return "", err
	}
	return target, release.Preflight(ctx, target, ver, request.OS, request.Arch)
}

func (node *Node) upgradePhase(phase string) error {
	node.mu.Lock()
	defer node.mu.Unlock()
	state := node.upgrade
	state.Phase = phase
	if err := node.saveUpgradeLocked(state); err != nil {
		return err
	}
	node.wake()
	return nil
}

func (node *Node) performUpgrade(ctx context.Context, request model.UpgradeRequest) error {
	path, err := node.download(ctx, request)
	if err != nil {
		return err
	}
	node.mu.Lock()
	alreadyDraining := node.drainingLocked()
	node.mu.Unlock()
	if !alreadyDraining {
		if err := node.upgradePhase("staged"); err != nil {
			return err
		}
	}
	if err := node.upgradePhase("draining"); err != nil {
		return err
	}
	if request.Force {
		node.mu.Lock()
		for _, cancel := range node.running {
			cancel()
		}
		node.mu.Unlock()
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		node.mu.Lock()
		flushed := node.connected && len(node.running) == 0 && len(node.results) == 0
		node.mu.Unlock()
		if flushed && len(node.health.pending(time.Now(), false)) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			node.wake()
		}
	}
	// Record the attempt before changing current; never modify last_good here.
	if err := node.upgradePhase("attempting"); err != nil {
		return err
	}
	if err := release.ReplaceLink(filepath.Join(node.BinDir, "current"), filepath.Base(path)); err != nil {
		return err
	}
	return node.upgradePhase("restarting")
}

func (node *Node) restart(ctx context.Context) error {
	if node.GuardianSocket != "" {
		client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", node.GuardianSocket)
		}}}
		defer client.CloseIdleConnections()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://guardian/restart", nil)
		if err != nil {
			return err
		}
		request.Header.Set("X-A2A-Hub-PID", fmt.Sprint(os.Getpid()))
		response, err := client.Do(request)
		if err != nil {
			return err
		}
		response.Body.Close()
		if response.StatusCode != http.StatusAccepted {
			return fmt.Errorf("guardian restart HTTP %d", response.StatusCode)
		}
	}
	node.fail(ErrUpgradeRestart)
	return ErrUpgradeRestart
}
