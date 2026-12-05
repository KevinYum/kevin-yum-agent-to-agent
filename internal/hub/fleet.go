package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/release"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/version"
	"github.com/google/uuid"
)

type DesiredRelease struct {
	OperationID string           `json:"operation_id"`
	Version     string           `json:"version"`
	Commit      string           `json:"commit"`
	Nodes       []string         `json:"nodes"`
	Hub         bool             `json:"hub"`
	Force       bool             `json:"force"`
	Manifest    release.Manifest `json:"manifest"`
}

type FleetNode struct {
	Seen                    bool            `json:"seen"`
	Name                    string          `json:"name"`
	State                   model.Readiness `json:"state"`
	OS                      string          `json:"os"`
	Arch                    string          `json:"arch"`
	Version                 string          `json:"version"`
	Commit                  string          `json:"commit"`
	Caps                    []string        `json:"caps"`
	UpgradeCapable          bool            `json:"upgrade_capable"`
	ActiveTurns             int             `json:"active_turns"`
	Draining                bool            `json:"draining"`
	TargetVersion           string          `json:"target_version"`
	LastUpgradeErr          string          `json:"last_upgrade_err"`
	Converged               bool            `json:"converged"`
	ManualBootstrapRequired bool            `json:"manual_bootstrap_required"`
	OperationID             string          `json:"operation_id"`
	Phase                   string          `json:"phase"`
	Targeted                bool            `json:"targeted"`
}

type FleetStatus struct {
	Hub struct {
		version.BuildInfo
		ReleasesDir string `json:"releases_dir"`
	} `json:"hub"`
	Desired   *DesiredRelease `json:"desired_release"`
	Nodes     []FleetNode     `json:"nodes"`
	Converged bool            `json:"converged"`
}

func (hub *Hub) serveRelease(writer http.ResponseWriter, request *http.Request) {
	if !hub.Broker.Authorized(request, "") {
		http.Error(writer, "forbidden", http.StatusForbidden)
		return
	}
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		writer.Header().Set("Allow", "GET, HEAD")
		http.Error(writer, "read only", http.StatusMethodNotAllowed)
		return
	}
	ver, path, ok := strings.Cut(strings.TrimPrefix(request.URL.Path, "/releases/"), "/")
	if !ok || !release.ValidVersion(ver) {
		http.NotFound(writer, request)
		return
	}
	if _, err := release.SanitizeRelPath(path); err != nil {
		http.NotFound(writer, request)
		return
	}
	root, err := os.OpenRoot(hub.Config.ReleasesDir)
	if err != nil {
		http.NotFound(writer, request)
		return
	}
	defer root.Close()
	file, err := root.Open(ver + "/" + path)
	if err != nil {
		http.NotFound(writer, request)
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		http.NotFound(writer, request)
		return
	}
	writer.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(writer, request, info.Name(), info.ModTime(), file)
}

func (hub *Hub) readFleet(ctx context.Context) (*DesiredRelease, error) {
	raw, err := hub.Store.Meta(ctx, "fleet_desired_release")
	if err != nil || raw == "" {
		return nil, err
	}
	var desired DesiredRelease
	if err := json.Unmarshal([]byte(raw), &desired); err != nil {
		return nil, err
	}
	return &desired, nil
}

func (hub *Hub) readFleetNode(ctx context.Context, name string) (FleetNode, error) {
	result := FleetNode{Name: name}
	raw, err := hub.Store.Meta(ctx, "fleet_node_status:"+name)
	if err == nil && raw != "" {
		err = json.Unmarshal([]byte(raw), &result)
	}
	return result, err
}

func setFleetJSON(tx *store.Tx, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return tx.SetMeta(key, string(data))
}

func (hub *Hub) saveFleetNode(ctx context.Context, status FleetNode) error {
	return hub.Store.Write(ctx, func(tx *store.Tx) error { return setFleetJSON(tx, "fleet_node_status:"+status.Name, status) })
}

func (hub *Hub) fleetHello(ctx context.Context, name string, envelope model.Envelope) error {
	hub.fleetMu.Lock()
	defer hub.fleetMu.Unlock()
	var hello model.NodeHello
	if err := json.Unmarshal(envelope.Payload, &hello); err != nil {
		return err
	}
	status, err := hub.readFleetNode(ctx, name)
	if err != nil {
		return err
	}
	status.Version, status.Commit, status.OS, status.Arch = hello.Version, hello.Commit, hello.OS, hello.Arch
	status.Seen = true
	status.Caps, status.Draining = hello.Caps, hello.Draining
	status.UpgradeCapable = slices.Contains(hello.Caps, model.UpgradeV1)
	if hello.UpgradeOperationID != "" && hello.UpgradeOperationID == status.OperationID && hello.LastUpgradeErr != "" {
		status.Phase, status.LastUpgradeErr, status.Draining = "failed", hello.LastUpgradeErr, false
	}
	desired, err := hub.readFleet(ctx)
	if err != nil {
		return err
	}
	if desired != nil && slices.Contains(desired.Nodes, name) && hello.Version == desired.Version {
		status.Phase, status.Converged = "converged", true
		status.Draining, status.LastUpgradeErr, status.TargetVersion = false, "", ""
		hub.Broker.SetUpgrade(name, desired.OperationID, "", false, "")
	}
	return hub.saveFleetNode(ctx, status)
}

func (hub *Hub) reconcileFleetNode(ctx context.Context, name string) error {
	hub.fleetMu.Lock()
	defer hub.fleetMu.Unlock()
	return hub.sendFleetNode(ctx, name)
}

func (hub *Hub) sendFleetNode(ctx context.Context, name string) error {
	desired, err := hub.readFleet(ctx)
	if err != nil || desired == nil || !slices.Contains(desired.Nodes, name) {
		return err
	}
	status, err := hub.readFleetNode(ctx, name)
	if err != nil {
		return err
	}
	inventory := hub.Broker.Status(name)
	if inventory.Version == desired.Version {
		status.OperationID, status.Phase, status.Converged = desired.OperationID, "converged", true
		status.Draining, status.LastUpgradeErr, status.TargetVersion = false, "", ""
		if err := hub.saveFleetNode(ctx, status); err != nil {
			return err
		}
		hub.Broker.SetUpgrade(name, desired.OperationID, "", false, "")
		return nil
	}
	if status.OperationID == desired.OperationID && status.Phase == "failed" {
		hub.Broker.SetUpgrade(name, desired.OperationID, desired.Version, false, status.LastUpgradeErr)
		return nil
	}
	if inventory.State != model.Ready || !slices.Contains(inventory.Caps, model.UpgradeV1) {
		return nil
	}
	artifact, err := desired.Manifest.FindArtifact(inventory.OS, inventory.Arch, "a2a")
	if err != nil {
		status.Phase, status.LastUpgradeErr = "failed", err.Error()
		return hub.saveFleetNode(ctx, status)
	}
	request := model.UpgradeRequest{OperationID: desired.OperationID, Version: desired.Version, Commit: desired.Commit,
		OS: artifact.OS, Arch: artifact.Arch, Path: desired.Version + "/" + artifact.Path, Size: artifact.Size, SHA256: artifact.SHA256, Force: desired.Force}
	// Fence before sending: a queued dispatch must not race the node's drain transition.
	hub.Broker.SetUpgrade(name, desired.OperationID, desired.Version, true, "")
	return hub.Broker.SendUpgrade(ctx, name, request)
}

func (hub *Hub) upgradeReport(ctx context.Context, name string, envelope model.Envelope) error {
	hub.fleetMu.Lock()
	defer hub.fleetMu.Unlock()
	var report model.UpgradeReport
	if err := json.Unmarshal(envelope.Payload, &report); err != nil {
		return err
	}
	desired, err := hub.readFleet(ctx)
	if err != nil || desired == nil {
		return err
	}
	if report.OperationID != desired.OperationID || report.Version != desired.Version || !slices.Contains(desired.Nodes, name) {
		return nil
	}
	status, err := hub.readFleetNode(ctx, name)
	if err != nil {
		return err
	}
	if status.Phase == "failed" || status.Version == desired.Version {
		return nil
	}
	status.Phase, status.LastUpgradeErr = report.Phase, report.Error
	status.Draining = report.Phase != "failed"
	if err := hub.saveFleetNode(ctx, status); err != nil {
		return err
	}
	hub.Broker.SetUpgrade(name, report.OperationID, report.Version, status.Draining, report.Error)
	return nil
}

func (hub *Hub) fleetStatus(ctx context.Context) (FleetStatus, error) {
	hub.fleetMu.Lock()
	defer hub.fleetMu.Unlock()
	return hub.fleetStatusLocked(ctx)
}

func (hub *Hub) fleetStatusLocked(ctx context.Context) (FleetStatus, error) {
	result := FleetStatus{Nodes: []FleetNode{}, Converged: true}
	result.Hub.BuildInfo, result.Hub.ReleasesDir = version.Info(), hub.Config.ReleasesDir
	desired, err := hub.readFleet(ctx)
	if err != nil {
		return result, err
	}
	result.Desired = desired
	turns, err := hub.Store.Turns(ctx, "WHERE phase='Running'")
	if err != nil {
		return result, err
	}
	for name, live := range hub.Broker.States() {
		status, err := hub.readFleetNode(ctx, name)
		if err != nil {
			return result, err
		}
		status.State = live.State
		if live.RunEpoch != "" || live.State == model.Ready {
			status.Version, status.Commit, status.OS, status.Arch = live.Version, live.Commit, live.OS, live.Arch
			status.Caps, status.Draining = live.Caps, live.Draining
			if live.LastUpgradeErr != "" {
				status.LastUpgradeErr = live.LastUpgradeErr
			}
		}
		status.UpgradeCapable = slices.Contains(status.Caps, model.UpgradeV1)
		status.ManualBootstrapRequired = status.Seen && !status.UpgradeCapable
		status.Targeted = desired != nil && slices.Contains(desired.Nodes, name)
		status.Converged = !status.Targeted || status.Version == desired.Version
		if status.Targeted && !status.Converged {
			status.TargetVersion = desired.Version
			result.Converged = false
		}
		status.ActiveTurns = 0
		for _, turn := range turns {
			if turn.Request != nil && turn.Request.Agent.Node == name {
				status.ActiveTurns++
			}
		}
		result.Nodes = append(result.Nodes, status)
	}
	sort.Slice(result.Nodes, func(i, j int) bool { return result.Nodes[i].Name < result.Nodes[j].Name })
	if desired != nil && desired.Hub && version.Version != desired.Version {
		result.Converged = false
	}
	return result, nil
}

func (hub *Hub) fleetUpgrade(ctx context.Context, command Command) (any, error) {
	if !release.ValidVersion(command.Version) {
		return nil, errors.New("valid --version is required")
	}
	directory := filepath.Join(hub.Config.ReleasesDir, command.Version)
	manifest, err := release.LoadManifest(filepath.Join(directory, "manifest.json"))
	if err != nil {
		return nil, err
	}
	if manifest.Version != command.Version {
		return nil, errors.New("manifest version mismatch")
	}
	for _, artifact := range manifest.Artifacts {
		path := filepath.Join(directory, artifact.Path)
		if err := release.VerifyFile(path, artifact.Size, artifact.SHA256); err != nil {
			return nil, fmt.Errorf("%s: %w", artifact.Path, err)
		}
	}
	states := hub.Broker.States()
	var names []string
	if command.Nodes == "" || command.Nodes == "all" {
		for name := range states {
			names = append(names, name)
		}
	} else {
		for _, name := range strings.Split(command.Nodes, ",") {
			if _, ok := states[name]; !ok {
				return nil, fmt.Errorf("unknown node %q", name)
			}
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
	}
	sort.Strings(names)
	hub.fleetMu.Lock()
	defer hub.fleetMu.Unlock()
	if command.BinDir != "" {
		if !command.Hub {
			return nil, errors.New("--bin-dir requires --hub")
		}
		identity := version.Info()
		artifact, err := manifest.FindArtifact(identity.OS, identity.Arch, "a2a")
		if err != nil {
			return nil, err
		}
		if err := release.StageBinary(ctx, filepath.Join(directory, artifact.Path), command.BinDir, manifest.Version, artifact); err != nil {
			return nil, err
		}
	}
	desired := DesiredRelease{OperationID: uuid.NewString(), Version: manifest.Version, Commit: manifest.Commit,
		Nodes: names, Hub: command.Hub, Force: command.Force, Manifest: manifest}
	if err := hub.Store.Write(ctx, func(tx *store.Tx) error {
		if err := setFleetJSON(tx, "fleet_desired_release", desired); err != nil {
			return err
		}
		for _, name := range names {
			raw, err := tx.Meta("fleet_node_status:" + name)
			if err != nil {
				return err
			}
			status := FleetNode{Name: name}
			if raw != "" {
				if err := json.Unmarshal([]byte(raw), &status); err != nil {
					return err
				}
			}
			status.OperationID, status.TargetVersion, status.Phase = desired.OperationID, desired.Version, "pending"
			status.LastUpgradeErr, status.Draining, status.Converged = "", false, status.Version == desired.Version
			if err := setFleetJSON(tx, "fleet_node_status:"+name, status); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	for _, name := range names {
		// A transport failure leaves durable intent pending for the next hello.
		if err := hub.sendFleetNode(ctx, name); err != nil && ctx.Err() != nil {
			return nil, err
		}
	}
	if command.Hub {
		if err := hub.Reconciler.PendingRestart(ctx, command.TurnID); err != nil {
			return nil, err
		}
	}
	return hub.fleetStatusLocked(ctx)
}
