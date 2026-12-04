package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/reconciler"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/store"
)

func (hub *Hub) MigrateV1(ctx context.Context, root string) ([]string, error) {
	if root == "" {
		return nil, errors.New("explicit v1 tasks directory is required")
	}
	files, err := filepath.Glob(filepath.Join(root, "*", "manifest.json"))
	if err != nil {
		return nil, err
	}
	imported := []string{}
	for _, path := range files {
		data, err := os.ReadFile(path)
		if err != nil {
			return imported, err
		}
		var manifest struct {
			TaskID             string   `json:"task_id"`
			Slug               string   `json:"initial_slug"`
			Status             string   `json:"status"`
			Persistent         bool     `json:"persistent"`
			Repos              []string `json:"repos"`
			LastSeenCreateTime int64    `json:"last_seen_create_time"`
			Feishu             struct {
				ChatID              string `json:"chat_id"`
				AppID               string `json:"bot_app_id"`
				StatusCardMessageID string `json:"status_card_message_id"`
			} `json:"feishu"`
			Roles map[string]struct {
				Enabled        bool   `json:"enabled"`
				Agent          string `json:"agent"`
				Host           string `json:"host"`
				Model          string `json:"model"`
				ModelRoute     string `json:"model_route"`
				CodexModel     string `json:"codex_model"`
				CodexProvider  string `json:"codex_provider"`
				WorktreeBranch string `json:"worktree_branch"`
				Workdir        string `json:"workdir"`
				Session        string `json:"cli_session_id"`
			} `json:"roles"`
		}
		if err := json.Unmarshal(data, &manifest); err != nil {
			return imported, err
		}
		if manifest.TaskID == "" || manifest.Feishu.ChatID == "" {
			return imported, fmt.Errorf("invalid manifest %s", path)
		}
		if manifest.Feishu.AppID != "" && hub.Config.AppID != "" && manifest.Feishu.AppID != hub.Config.AppID {
			return imported, fmt.Errorf("migration refuses different app in %s", path)
		}
		if _, exists := manifest.Roles["coordinator"]; !exists {
			return imported, errors.New("v1 manifest has no coordinator")
		}
		changed := false
		err = hub.Store.Write(ctx, func(transaction *store.Tx) error {
			key := "migrate-v1:" + manifest.TaskID
			previous, err := transaction.Meta(key)
			if err != nil || previous != "" {
				return err
			}
			room := model.Room{RoomID: manifest.TaskID, Slug: manifest.Slug, ChatID: manifest.Feishu.ChatID,
				Kind: "task", Persistent: manifest.Persistent, Status: manifest.Status, Workdirs: manifest.Repos,
				LastSeenCreateTime: manifest.LastSeenCreateTime}
			if manifest.Feishu.StatusCardMessageID != "" {
				room.PinnedCardID = manifest.Feishu.StatusCardMessageID
				room.PinnedCardCreatedAt = time.Now().Unix()
			}
			if room.LastSeenCreateTime == 0 {
				room.LastSeenCreateTime = time.Now().UnixMilli()
			}
			if room.Slug == "" {
				room.Slug = filepath.Base(filepath.Dir(path))
			}
			if room.Persistent {
				room.Kind = "concierge"
			}
			if room.Status == "" {
				room.Status = "paused"
			}
			var count int
			if err := transaction.QueryRow("SELECT COUNT(*) FROM rooms WHERE room_id=? OR chat_id=?", room.RoomID, room.ChatID).Scan(&count); err != nil {
				return err
			}
			if count != 0 {
				return errors.New("migration would overwrite an existing room")
			}
			if err := transaction.PutRoom(room); err != nil {
				return err
			}
			for role, spec := range manifest.Roles {
				if spec.Agent == "none" && role != "coordinator" {
					continue
				}
				playbook := ""
				if role == "auditor" {
					role, playbook = "worker-reviewer", "auditor"
				}
				runner := map[string]string{"antigravity": "agy", "codex": "codex", "claude-code": "claude"}[spec.Agent]
				workdir := spec.Workdir
				if workdir == "" && len(manifest.Repos) > 0 {
					workdir = manifest.Repos[0]
				}
				if workdir == "" {
					workdir = filepath.Dir(path)
				}
				modelName := spec.Model
				if modelName == "" {
					if runner == "codex" {
						modelName = spec.CodexModel
					} else if _, suffix, found := strings.Cut(spec.ModelRoute, ":"); found {
						modelName = suffix
					}
				}
				agent := model.Agent{RoomID: room.RoomID, RoleID: role, RoleType: "worker", Node: strings.ToLower(spec.Host),
					Runner: runner, Model: modelName, Provider: spec.CodexProvider, Workdir: workdir, WorktreeBranch: spec.WorktreeBranch, SessionID: spec.Session, StepIndex: -1,
					Enabled: spec.Enabled, Playbook: playbook}
				if role == "coordinator" {
					agent.RoleType = "coordinator"
				}
				if err := reconciler.ValidateAgent(agent); err != nil {
					return err
				}
				if err := transaction.PutAgent(agent); err != nil {
					return err
				}
			}
			changed = true
			return transaction.SetMeta(key, path)
		})
		if err != nil {
			return imported, err
		}
		if changed {
			imported = append(imported, manifest.TaskID)
		}
	}
	hub.Reconciler.Wake()
	return imported, nil
}
