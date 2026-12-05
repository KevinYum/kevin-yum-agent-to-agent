package model

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/google/uuid"
)

type NodeConfig struct {
	Name  string `json:"name"`
	Token string `json:"-"`
}

type Readiness string

const (
	Ready    Readiness = "Ready"
	NotReady Readiness = "NotReady"
)

type NodeStatus struct {
	Version            string
	Commit             string
	OS                 string
	Arch               string
	Draining           bool
	TargetVersion      string
	LastUpgradeErr     string
	UpgradeOperationID string
	State              Readiness
	LastLeaseMono      time.Time
	StateChangedAt     time.Time
	RunEpoch           string
	Caps               []string
}

const HealthRequestV1 = "health_req_v1"
const UpgradeV1 = "upgrade_v1"
const GPTRouterV1 = "gpt_router_v1"
const CodexSessionPoolV1 = "codex_session_pool_v1"

type RequestMetricSnapshot struct {
	Node      string `json:"node"`
	RunEpoch  string `json:"run_epoch"`
	TurnID    string `json:"turn_id"`
	Runner    string `json:"runner"`
	Provider  string `json:"provider"`
	Model     string `json:"model"`
	Minute    int64  `json:"minute"`
	OK        int64  `json:"ok"`
	Err       int64  `json:"err"`
	FairShare int64  `json:"fair_share"`
	Queue     int64  `json:"queue"`
	HTTP      int64  `json:"http"`
	Timeout   int64  `json:"timeout"`
	Quota     int64  `json:"quota"`
	Reconnect int64  `json:"reconnect"`
	Other     int64  `json:"other"`
}

type RequestMetricKey struct {
	Node, RunEpoch, TurnID, Runner, Provider, Model string
	Minute                                          int64
}

func (snapshot RequestMetricSnapshot) Key() RequestMetricKey {
	return RequestMetricKey{snapshot.Node, snapshot.RunEpoch, snapshot.TurnID, snapshot.Runner,
		snapshot.Provider, snapshot.Model, snapshot.Minute}
}

type Room struct {
	RoomID              string   `json:"room_id"`
	Slug                string   `json:"slug"`
	ChatID              string   `json:"chat_id"`
	Kind                string   `json:"kind"`
	Persistent          bool     `json:"persistent"`
	Status              string   `json:"status"`
	PinnedCardID        string   `json:"pinned_card_id"`
	PinnedCardCreatedAt int64    `json:"pinned_card_created_at"`
	Workdirs            []string `json:"workdirs"`
	LastSeenCreateTime  int64    `json:"last_seen_create_time"`
}

type Agent struct {
	RoomID         string `json:"room_id"`
	RoleID         string `json:"role_id"`
	RoleType       string `json:"role_type"`
	Node           string `json:"node"`
	Runner         string `json:"runner"`
	Model          string `json:"model"`
	Provider       string `json:"provider"`
	Workdir        string `json:"workdir"`
	WorktreeBranch string `json:"worktree_branch"`
	SessionID      string `json:"session_id"`
	SessionEpoch   int64  `json:"session_epoch"`
	StepIndex      int64  `json:"step_index"`
	Playbook       string `json:"playbook"`
	Readonly       bool   `json:"readonly"`
	Enabled        bool   `json:"enabled"`
}

type Phase string

const (
	Queued      Phase = "Queued"
	Running     Phase = "Running"
	Succeeded   Phase = "Succeeded"
	Failed      Phase = "Failed"
	Interrupted Phase = "Interrupted"
)

func (phase Phase) Terminal() bool {
	return phase == Succeeded || phase == Failed || phase == Interrupted
}

type Turn struct {
	WorkflowNodeID string   `json:"workflow_node_id"`
	WorkflowID     string   `json:"workflow_id"`
	TurnID         string   `json:"turn_id"`
	RoomID         string   `json:"room_id"`
	RoleID         string   `json:"role_id"`
	Phase          Phase    `json:"phase"`
	Reason         string   `json:"reason"`
	CauseID        string   `json:"cause_id"`
	ParentTurnID   string   `json:"parent_turn_id"`
	SessionEpoch   int64    `json:"session_epoch"`
	Trigger        string   `json:"trigger"`
	Preemptible    bool     `json:"preemptible"`
	InputIDs       []string `json:"input_ids"`
	Prompt         string   `json:"prompt"`
	CreatedAt      int64    `json:"created_at"`
	Request        *Start   `json:"-"`
	Result         *Result  `json:"result,omitempty"`
}

type InboxEvent struct {
	CallerTurnID      string `json:"-"`
	MessageID         string `json:"message_id"`
	RoomID            string `json:"room_id"`
	SenderOpenID      string `json:"sender_open_id"`
	Source            string `json:"source"`
	TargetRole        string `json:"target_role"`
	Body              string `json:"body"`
	State             string `json:"state"`
	CommittedByTurnID string `json:"committed_by_turn_id"`
	CreatedAt         int64  `json:"created_at"`
}

type OutboxItem struct {
	Meta        json.RawMessage `json:"meta_json,omitempty"`
	OutboxID    string          `json:"outbox_id"`
	RoomID      string          `json:"room_id"`
	TurnID      string          `json:"turn_id"`
	Kind        string          `json:"kind"`
	FeishuUUID  string          `json:"feishu_uuid"`
	Payload     json.RawMessage `json:"payload_json"`
	State       string          `json:"state"`
	Attempts    int             `json:"attempts"`
	NextRetryAt int64           `json:"next_retry_at"`
}

type Event struct {
	ID        string          `json:"id"`
	RoomID    string          `json:"room_id"`
	TurnID    string          `json:"turn_id"`
	Kind      string          `json:"kind"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt int64           `json:"created_at"`
}

type Timer struct {
	ID        string `json:"id"`
	RoomID    string `json:"room_id"`
	RoleID    string `json:"role_id"`
	CauseID   string `json:"cause_id"`
	Body      string `json:"body"`
	DueAt     int64  `json:"due_at"`
	Remaining int    `json:"remaining"`
	Interval  int64  `json:"interval"`
}

type HealthSignals struct {
	Quota     int      `json:"quota"`
	FairShare int      `json:"fair_share"`
	Queue     int      `json:"queue"`
	Reconnect int      `json:"reconnect"`
	HTTP      int      `json:"http_4xx_5xx"`
	Timeout   int      `json:"timeout"`
	Total     int      `json:"total"`
	Samples   []string `json:"samples"`
}

type ModelHealthSample struct {
	SignalVersion int           `json:"signal_version"`
	Duration      float64       `json:"duration_sec"`
	MaxWait       float64       `json:"max_model_wait_sec"`
	SlowWaitCount int           `json:"slow_wait_count"`
	SlowThreshold float64       `json:"slow_wait_threshold_sec"`
	Signals       HealthSignals `json:"error_queue_events"`
	Error         bool          `json:"error"`
	Interrupted   bool          `json:"interrupted"`
}

func ModelName(name string) string {
	if name = strings.TrimSpace(name); name != "" {
		return name
	}
	return "default"
}

type MessageType string

const (
	Hello         MessageType = "hello"
	Ping          MessageType = "ping"
	Pong          MessageType = "pong"
	StartTurn     MessageType = "start_turn"
	CancelTurn    MessageType = "cancel_turn"
	Accepted      MessageType = "accepted"
	TurnResult    MessageType = "result"
	ResultAck     MessageType = "result_ack"
	HealthReport  MessageType = "health_report"
	HealthAck     MessageType = "health_ack"
	UpgradeNode   MessageType = "upgrade_node"
	UpgradeStatus MessageType = "upgrade_status"
)

type Envelope struct {
	Type         MessageType     `json:"type"`
	ID           string          `json:"id"`
	TurnID       string          `json:"turn_id"`
	SessionEpoch int64           `json:"session_epoch"`
	Payload      json.RawMessage `json:"payload"`
}

func Wrap(kind MessageType, turnID string, epoch int64, payload any) Envelope {
	data, _ := json.Marshal(payload)
	return Envelope{Type: kind, ID: uuid.NewString(), TurnID: turnID, SessionEpoch: epoch, Payload: data}
}

type SessionRef struct {
	ID             string `json:"id,omitempty"`
	Path           string `json:"path,omitempty"`
	Node           string `json:"node,omitempty"`
	ProgressSeq    int64  `json:"progress_seq,omitempty"`
	HandoffFromID  string `json:"handoff_from_id,omitempty"`
	HandoffFromSeq int64  `json:"handoff_from_seq,omitempty"`
	GuideHash      string `json:"guide_hash,omitempty"`
}

type SessionPool struct {
	Epoch    int64                 `json:"epoch"`
	LastSlot string                `json:"last_slot,omitempty"`
	LastSeq  int64                 `json:"last_seq,omitempty"`
	Slots    map[string]SessionRef `json:"slots,omitempty"`
}

type SessionUpdate struct {
	Slot           string `json:"slot"`
	ID             string `json:"id,omitempty"`
	Path           string `json:"path,omitempty"`
	Node           string `json:"node,omitempty"`
	MadeProgress   bool   `json:"made_progress,omitempty"`
	Clear          bool   `json:"clear,omitempty"`
	HandoffFromID  string `json:"handoff_from_id,omitempty"`
	HandoffFromSeq int64  `json:"handoff_from_seq,omitempty"`
	GuideHash      string `json:"guide_hash,omitempty"`
}

func (pool *SessionPool) Apply(update SessionUpdate) {
	if update.Slot == "" {
		return
	}
	if pool.Slots == nil {
		pool.Slots = make(map[string]SessionRef)
	}
	ref := pool.Slots[update.Slot]
	if update.ID != "" {
		ref.ID = update.ID
	}
	if update.Path != "" {
		ref.Path = update.Path
	}
	if update.Node != "" {
		ref.Node = update.Node
	}
	if update.MadeProgress {
		pool.LastSeq++
		ref.ProgressSeq, pool.LastSlot = pool.LastSeq, update.Slot
	}
	if update.HandoffFromID != "" {
		ref.HandoffFromID, ref.HandoffFromSeq = update.HandoffFromID, update.HandoffFromSeq
	}
	if update.GuideHash != "" {
		ref.GuideHash = update.GuideHash
	}
	if update.Clear {
		ref.ID, ref.GuideHash = "", ""
	}
	pool.Slots[update.Slot] = ref
}

type Start struct {
	SessionPool    *SessionPool `json:"session_pool,omitempty"`
	Guide          string       `json:"guide,omitempty"`
	RouterBaseURL  string       `json:"-"`
	RouterToken    string       `json:"-"`
	AdminSocket    string       `json:"admin_socket"`
	TimeoutSeconds int          `json:"timeout_seconds"`
	TurnID         string       `json:"turn_id"`
	SessionEpoch   int64        `json:"session_epoch"`
	Agent          Agent        `json:"agent"`
	Prompt         string       `json:"prompt"`
	InputIDs       []string     `json:"input_ids"`
	GuideHash      string       `json:"guide_hash,omitempty"`
}

type Result struct {
	SessionUpdates    []SessionUpdate   `json:"session_updates,omitempty"`
	MadeProgress      bool              `json:"-"`
	TurnID            string            `json:"turn_id"`
	SessionEpoch      int64             `json:"session_epoch"`
	Phase             Phase             `json:"phase"`
	Reason            string            `json:"reason"`
	SessionID         string            `json:"session_id"`
	StepIndex         int64             `json:"step_index"`
	InputEvidence     string            `json:"input_evidence"`
	CommittedInputIDs []string          `json:"committed_input_ids"`
	ClearSession      bool              `json:"clear_session"`
	Reply             string            `json:"reply"`
	ExitCode          int               `json:"exit_code"`
	Health            ModelHealthSample `json:"health"`
}

type RunningTurn struct {
	TurnID       string `json:"turn_id"`
	SessionEpoch int64  `json:"session_epoch"`
}

type NodeHello struct {
	Version            string        `json:"version,omitempty"`
	Commit             string        `json:"commit,omitempty"`
	OS                 string        `json:"os,omitempty"`
	Arch               string        `json:"arch,omitempty"`
	Draining           bool          `json:"draining,omitempty"`
	TargetVersion      string        `json:"target_version,omitempty"`
	LastUpgradeErr     string        `json:"last_upgrade_err,omitempty"`
	UpgradeOperationID string        `json:"upgrade_operation_id,omitempty"`
	RunEpoch           string        `json:"run_epoch,omitempty"`
	Caps               []string      `json:"caps,omitempty"`
	RunningTurns       []RunningTurn `json:"running_turns"`
	Results            []Result      `json:"results"`
}

type UpgradeRequest struct {
	OperationID string `json:"operation_id"`
	Version     string `json:"version"`
	Commit      string `json:"commit"`
	OS          string `json:"os"`
	Arch        string `json:"arch"`
	Path        string `json:"path"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
	Force       bool   `json:"force"`
}

type UpgradeReport struct {
	OperationID string `json:"operation_id"`
	Version     string `json:"version"`
	Phase       string `json:"phase"`
	Error       string `json:"error,omitempty"`
}
