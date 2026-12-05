package reconciler

import (
	"fmt"
	"strings"

	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/model"
	"github.com/KevinYum/kevin-yum-agent-to-agent/internal/workflow"
)

const (
	workflowPromptBudget      = 64 * 1024
	workflowStatePromptBudget = 2 * 1024
)

func workflowSafetyBudget(nodes int) int {
	return max(1000, nodes*20)
}

func workflowPrompt(wf model.Workflow, node model.WorkflowNode) string {
	state := wf.State.Nodes[node.ID]
	budget := workflowPromptBudget - len(codexGuardrail) - 2
	if node.Role == "coordinator" {
		budget -= len(coordinatorGuide) + 2 + workflowStatePromptBudget
	}
	var prompt strings.Builder
	fmt.Fprintf(&prompt, "[WORKFLOW_NODE] id=%s title=%s attempt=%d/%d workflow_id=%s\n%s\n",
		node.ID, node.Title, state.Attempts+1, 1+node.MaxRetries+state.ExtraRetries, wf.WorkflowID, node.Prompt)
	const upstreamHeader = "[UPSTREAM_OUTPUTS]\n"
	references := make([]string, len(node.DependsOn))
	remaining := 32*1024 - len(upstreamHeader)
	for index, parent := range node.DependsOn {
		references[index] = fmt.Sprintf("id=%s turn_id=%s\n", parent, wf.State.Nodes[parent].LastTurnID)
		remaining -= len(references[index]) + 1
	}
	prompt.WriteString(upstreamHeader)
	for index, parent := range node.DependsOn {
		prompt.WriteString(references[index])
		share := max(0, remaining/(len(node.DependsOn)-index))
		summary := workflow.TruncateBytes(workflow.Truncate(wf.State.Nodes[parent].LastSummary, 1000), share)
		prompt.WriteString(summary)
		prompt.WriteByte('\n')
		remaining -= len(summary)
	}
	if state.RetryFeedback != "" {
		header := "[RETRY_FEEDBACK]\n"
		prompt.WriteString(header)
		prompt.WriteString(workflow.TruncateBytes(state.RetryFeedback, budget-prompt.Len()))
	}
	return workflow.TruncateBytes(prompt.String(), budget)
}
