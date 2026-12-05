package node

import (
	"os"
	"path/filepath"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/gptrouter"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

func (node *Node) gptRouter() *gptrouter.Server {
	node.routerMu.Lock()
	defer node.routerMu.Unlock()
	if node.routerClosed {
		return nil
	}
	if node.routerChecked {
		return node.router
	}
	node.routerChecked = true
	path := node.CodexConfigPath
	if path == "" {
		directory := os.Getenv("CODEX_HOME")
		if directory == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil
			}
			directory = filepath.Join(home, ".codex")
		}
		path = filepath.Join(directory, "config.toml")
	}
	config, err := gptrouter.LoadFromCodexConfig(path)
	if err != nil {
		return nil
	}
	config.OnMetric = node.routerMetric
	node.router, _ = gptrouter.New(config)
	return node.router
}

func (node *Node) RouterStatus() (gptrouter.RouterStatus, bool) {
	node.routerMu.Lock()
	defer node.routerMu.Unlock()
	if node.router == nil || node.routerClosed {
		return gptrouter.RouterStatus{}, false
	}
	return node.router.Status(), true
}

func (node *Node) closeRouter() {
	node.routerMu.Lock()
	defer node.routerMu.Unlock()
	node.routerClosed = true
	if node.router != nil {
		_ = node.router.Close()
	}
}

func (node *Node) routerMetric(turnID, provider, modelName string, ok bool, tags gptrouter.MetricTags, at time.Time) {
	if tags.Cancelled {
		return
	}
	snapshot := model.RequestMetricSnapshot{Node: node.Name, RunEpoch: node.RunEpoch, TurnID: turnID,
		Runner: "codex", Provider: provider, Model: modelName, Minute: at.Unix() / 60 * 60}
	if ok {
		snapshot.OK = 1
	} else {
		snapshot.Err = 1
	}
	for _, tag := range []struct {
		set   bool
		count *int64
	}{
		{tags.FairShare, &snapshot.FairShare}, {tags.Queue, &snapshot.Queue},
		{tags.HTTP, &snapshot.HTTP}, {tags.Timeout, &snapshot.Timeout}, {tags.Quota, &snapshot.Quota},
		{tags.Other, &snapshot.Other},
	} {
		if tag.set {
			*tag.count = 1
		}
	}
	node.health.addRequest(snapshot)
	node.wake()
}
