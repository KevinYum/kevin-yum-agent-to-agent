package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
	"unicode/utf8"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
)

var nodeID = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)
var roleID = regexp.MustCompile(`^(coordinator|worker|worker-[a-z0-9][a-z0-9_-]*)$`)

const (
	MaxWorkflowNodes   = 128
	MaxWorkflowStages  = 16
	MaxNodePromptBytes = 16 * 1024
	MaxSpecBytes       = 2 * 1024 * 1024
)

func ValidID(id string) bool { return nodeID.MatchString(id) }

func ValidateSpec(spec *model.WorkflowSpec) error {
	if len(spec.Nodes) < 1 || len(spec.Nodes) > MaxWorkflowNodes {
		return errors.New("workflow requires 1..128 nodes")
	}
	if data, err := json.Marshal(spec); err != nil || len(data) > MaxSpecBytes {
		return errors.New("workflow spec exceeds 2 MiB")
	}
	if spec.MaxBounces < 0 {
		return errors.New("max_bounces must be nonnegative")
	}
	for _, node := range spec.Nodes {
		if len(node.Prompt) > MaxNodePromptBytes {
			return fmt.Errorf("node %q prompt exceeds 16 KiB", node.ID)
		}
		if !nodeID.MatchString(node.ID) || utf8.RuneCountInString(node.Title) > 40 ||
			!roleID.MatchString(node.Role) || node.MaxRetries < 0 || node.MaxRetries > 10 || node.MaxBounces < 0 ||
			(node.Notify != "" && node.Notify != model.NotifySilent && node.Notify != model.NotifyMilestone) {
			return fmt.Errorf("invalid workflow node %q", node.ID)
		}
	}
	if _, err := TopoOrder(*spec); err != nil {
		return err
	}
	if spec.MaxBounces == 0 {
		spec.MaxBounces = 3
	}
	if spec.Template == "" {
		spec.Template = "custom"
	}
	for index := range spec.Nodes {
		node := &spec.Nodes[index]
		ancestors := StrictAncestors(*spec, node.ID)
		seen := make(map[string]bool)
		for _, target := range node.RetryTo {
			if !ancestors[target] || seen[target] {
				return fmt.Errorf("retry_to %q on %q must be a unique strict ancestor", target, node.ID)
			}
			seen[target] = true
		}
		if node.MaxBounces == 0 {
			node.MaxBounces = 3
		}
		if node.Title == "" {
			node.Title = node.ID
		}
		if node.Notify == "" {
			node.Notify = model.NotifySilent
			if node.Role == "coordinator" {
				node.Notify = model.NotifyMilestone
			}
		}
	}
	if data, err := json.Marshal(spec); err != nil || len(data) > MaxSpecBytes {
		return errors.New("normalized workflow spec exceeds 2 MiB")
	}
	return nil
}

func TopoOrder(spec model.WorkflowSpec) ([]model.WorkflowNode, error) {
	nodes := make(map[string]model.WorkflowNode, len(spec.Nodes))
	degrees := make(map[string]int, len(spec.Nodes))
	children := make(map[string][]string)
	for _, node := range spec.Nodes {
		if _, exists := nodes[node.ID]; exists {
			return nil, fmt.Errorf("duplicate node %q", node.ID)
		}
		nodes[node.ID] = node
	}
	for _, node := range spec.Nodes {
		seen := make(map[string]bool)
		for _, parent := range node.DependsOn {
			if _, exists := nodes[parent]; !exists || seen[parent] {
				return nil, fmt.Errorf("invalid dependency %q on %q", parent, node.ID)
			}
			seen[parent] = true
			degrees[node.ID]++
			children[parent] = append(children[parent], node.ID)
		}
	}
	var ready []string
	for _, node := range spec.Nodes {
		if degrees[node.ID] == 0 {
			ready = append(ready, node.ID)
		}
	}
	var order []model.WorkflowNode
	for len(ready) > 0 {
		id := ready[0]
		ready = ready[1:]
		order = append(order, nodes[id])
		for _, child := range children[id] {
			degrees[child]--
			if degrees[child] == 0 {
				ready = append(ready, child)
			}
		}
	}
	if len(order) != len(nodes) {
		return nil, errors.New("workflow contains a cycle")
	}
	return order, nil
}

func StrictAncestors(spec model.WorkflowSpec, id string) map[string]bool {
	edges := make(map[string][]string)
	for _, node := range spec.Nodes {
		edges[node.ID] = node.DependsOn
	}
	return reachable(edges, id)
}

func Descendants(spec model.WorkflowSpec, id string) map[string]bool {
	edges := make(map[string][]string)
	for _, node := range spec.Nodes {
		for _, parent := range node.DependsOn {
			edges[parent] = append(edges[parent], node.ID)
		}
	}
	return reachable(edges, id)
}

func reachable(edges map[string][]string, id string) map[string]bool {
	seen := map[string]bool{id: true}
	queue := []string{id}
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		for _, next := range edges[current] {
			if !seen[next] {
				seen[next] = true
				queue = append(queue, next)
			}
		}
	}
	delete(seen, id)
	return seen
}

func Complete(state *model.WorkflowNodeState) bool {
	return state != nil && (state.Status == model.NodeDone || state.Status == model.NodeSkipped)
}

func DeriveStatus(spec model.WorkflowSpec, state model.WorkflowState) model.WorkflowStatus {
	if !state.Activated {
		return model.WorkflowDraft
	}
	done, gate := true, false
	for _, node := range spec.Nodes {
		current := state.Nodes[node.ID]
		if current != nil && current.Status == model.NodeFailed {
			return model.WorkflowFailed
		}
		gate = gate || (current != nil && current.Status == model.NodeWaitingGate)
		done = done && Complete(current)
	}
	if gate {
		return model.WorkflowWaitingGate
	}
	if done && state.PendingRevision == nil {
		return model.WorkflowDone
	}
	return model.WorkflowActive
}

func New(roomID string, spec model.WorkflowSpec) (model.Workflow, error) {
	if err := ValidateSpec(&spec); err != nil {
		return model.Workflow{}, err
	}
	now := time.Now().UnixMilli()
	state := model.WorkflowState{Nodes: make(map[string]*model.WorkflowNodeState)}
	for _, node := range spec.Nodes {
		state.Nodes[node.ID] = &model.WorkflowNodeState{Status: model.NodePending, UpdatedAt: now}
	}
	return model.Workflow{RoomID: roomID, WorkflowID: "default", Seq: 1, Template: spec.Template, Status: model.WorkflowDraft, Spec: spec, State: state, UpdatedAt: now}, nil
}

func Template(name string) (model.WorkflowSpec, error) {
	spec := model.WorkflowSpec{Template: name}
	switch name {
	case "none":
		return spec, nil
	case "dev-ship":
		spec.Nodes = []model.WorkflowNode{
			{ID: "design", Title: "设计确认", Role: "coordinator", HumanGate: true},
			{ID: "implement", Title: "代码实现与单测", Role: "worker-coder", DependsOn: []string{"design"}, MaxRetries: 2},
			{ID: "verify", Title: "验收交付", Role: "coordinator", DependsOn: []string{"implement"}, MaxRetries: 1, HumanGate: true},
		}
	case "batch-case":
		spec.Nodes = []model.WorkflowNode{
			{ID: "plan", Title: "方案与拆分", Role: "coordinator", HumanGate: true},
			{ID: "item-1", Title: "子任务 1", Role: "worker-1", DependsOn: []string{"plan"}, MaxRetries: 2},
			{ID: "aggregate", Title: "汇总验收", Role: "coordinator", DependsOn: []string{"item-1"}, MaxRetries: 1, HumanGate: true},
		}
	case "quick-fix":
		spec.Nodes = []model.WorkflowNode{{ID: "execute", Title: "执行与验收", Role: "coordinator", MaxRetries: 1, HumanGate: true}}
	default:
		return spec, fmt.Errorf("unknown workflow template %q", name)
	}
	err := ValidateSpec(&spec)
	return spec, err
}

func Truncate(text string, limit int) string {
	runes := []rune(text)
	if len(runes) > limit {
		return string(runes[:limit])
	}
	return text
}

func TruncateBytes(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	limit = max(0, limit)
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}
