package observation

import (
	"encoding/json"
	"fmt"

	"github.com/compforge/agent-ledger/go/common"
	view "github.com/compforge/agent-ledger/go/observation"
)

// Runtime receives observations from embedded loops and PiG JSON/RPC events.
// A host supplies exact StreamFn facts through Builder.Add and Complete.
type Runtime struct {
	*view.Builder
	tools map[string]string
}

func NewRuntime(id string) *Runtime {
	return &Runtime{view.NewBuilder(common.SessionRef{Source: "pig", ID: id}), map[string]string{}}
}

// ToolEvent is the call boundary shared by PiG JSON and RPC streams.
// Result is left in the original tool's format.
type ToolEvent struct {
	Type       string          `json:"type"`
	ToolCallID string          `json:"toolCallId"`
	ToolName   string          `json:"toolName"`
	Args       json.RawMessage `json:"args,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
	IsError    bool            `json:"isError,omitempty"`
}

// ObserveTool takes an explicit observation ID so repeated provider IDs across
// runs are distinct. The host should pass only execution starts and ends.
func (r *Runtime) ObserveTool(n view.Node, event ToolEvent) error {
	switch event.Type {
	case "tool_execution_start":
		n.Name = event.ToolName
		if event.ToolCallID == "" {
			return fmt.Errorf("missing PiG tool call ID")
		}
		err := r.Add(view.Nodes{&view.ToolCall{Node: n, ToolCallID: event.ToolCallID, Request: &common.CallRequest{ToolName: event.ToolName, Input: event.Args}}})
		if err == nil {
			r.tools[n.ID] = event.ToolCallID
		}
		return err
	case "tool_execution_end":
		if id, ok := r.tools[n.ID]; !ok || id != event.ToolCallID {
			return fmt.Errorf("no matching PiG tool start for %s", n.ID)
		}
		delete(r.tools, n.ID)
		status := "completed"
		if event.IsError {
			status = "failed"
		}
		return r.Complete(n.ID, n.FinishedAt, status, &common.CallResponse{Output: event.Result}, n.Evidence...)
	default:
		return fmt.Errorf("unexpected PiG tool event %q", event.Type)
	}
}
