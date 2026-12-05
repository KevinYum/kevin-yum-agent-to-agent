package model

type WorkflowStatus string

const (
	WorkflowDraft       WorkflowStatus = "draft"
	WorkflowActive      WorkflowStatus = "active"
	WorkflowWaitingGate WorkflowStatus = "waiting_gate"
	WorkflowDone        WorkflowStatus = "done"
	WorkflowFailed      WorkflowStatus = "failed"
)

type WorkflowNodeStatus string

const (
	NodePending     WorkflowNodeStatus = "pending"
	NodeRunning     WorkflowNodeStatus = "running"
	NodeWaitingGate WorkflowNodeStatus = "waiting_gate"
	NodeDone        WorkflowNodeStatus = "done"
	NodeFailed      WorkflowNodeStatus = "failed"
	NodeSkipped     WorkflowNodeStatus = "skipped"
)

type NotifyPolicy string

const (
	NotifySilent    NotifyPolicy = "silent"
	NotifyMilestone NotifyPolicy = "milestone"
)

type WorkflowNode struct {
	ID         string       `json:"id"`
	Title      string       `json:"title,omitempty"`
	Role       string       `json:"role"`
	DependsOn  []string     `json:"depends_on,omitempty"`
	RetryTo    []string     `json:"retry_to,omitempty"`
	MaxBounces int          `json:"max_bounces,omitempty"`
	MaxRetries int          `json:"max_retries"`
	Notify     NotifyPolicy `json:"notify,omitempty"`
	HumanGate  bool         `json:"human_gate,omitempty"`
	Prompt     string       `json:"prompt,omitempty"`
}

type WorkflowSpec struct {
	Checkpoint bool           `json:"checkpoint,omitempty"`
	Title      string         `json:"title,omitempty"`
	Template   string         `json:"template,omitempty"`
	MaxBounces int            `json:"max_bounces,omitempty"`
	Nodes      []WorkflowNode `json:"nodes"`
}

type WorkflowNodeState struct {
	Bounces       int                `json:"bounces,omitempty"`
	Status        WorkflowNodeStatus `json:"status"`
	Attempts      int                `json:"attempts"`
	TotalAttempts int                `json:"total_attempts"`
	ExtraRetries  int                `json:"extra_retries,omitempty"`
	ActiveTurnID  string             `json:"active_turn_id,omitempty"`
	LastTurnID    string             `json:"last_turn_id,omitempty"`
	LastSummary   string             `json:"last_summary,omitempty"`
	LastError     string             `json:"last_error,omitempty"`
	RetryFeedback string             `json:"retry_feedback,omitempty"`
	UpdatedAt     int64              `json:"updated_at"`
}

type WorkflowState struct {
	Revision         int                           `json:"revision,omitempty"`
	PendingRevision  *PendingRevision              `json:"pending_revision,omitempty"`
	CheckpointTurnID string                        `json:"checkpoint_turn_id,omitempty"`
	Activated        bool                          `json:"activated"`
	CauseID          string                        `json:"cause_id,omitempty"`
	Bounces          int                           `json:"bounces"`
	Nodes            map[string]*WorkflowNodeState `json:"nodes"`
}

type PendingRevision struct {
	BaseRevision int          `json:"base_revision"`
	Spec         WorkflowSpec `json:"spec"`
	HeldNodes    []string     `json:"held_nodes"`
	ApproveGate  string       `json:"approve_gate,omitempty"`
	Summary      string       `json:"summary"`
	ProposedAt   int64        `json:"proposed_at"`
}

type Workflow struct {
	WorkflowID string         `json:"workflow_id"`
	Seq        int            `json:"seq"`
	Archived   bool           `json:"archived"`
	RoomID     string         `json:"room_id"`
	Template   string         `json:"template"`
	Status     WorkflowStatus `json:"status"`
	Spec       WorkflowSpec   `json:"spec"`
	State      WorkflowState  `json:"state"`
	UpdatedAt  int64          `json:"updated_at"`
}
