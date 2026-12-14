package observation

import (
	"fmt"
	"github.com/compforge/agent-ledger/go/common"
	view "github.com/compforge/agent-ledger/go/observation"
)

// Runtime collects explicit observations from embedded PiG agents that use
// RunAgentLoop without a coding SessionManager. Hosts choose the durable call
// IDs and pass actual StreamFn requests and tool_execution_start arguments.
// Calls may overlap. Feed one session in observation order, then call Finish.
type Runtime struct {
	session view.SessionView
	pending map[string]int
}

func NewRuntime(id string) *Runtime {
	return &Runtime{session: view.SessionView{Session: common.SessionRef{Source: "pig", ID: id}, SchemaVersion: view.SessionSchemaVersion, Nodes: view.Nodes{}}, pending: map[string]int{}}
}

// Add accepts fully observed inputs/operations or the start of a call.
// Start nodes must carry a session-unique ID, including on retries.
func (r *Runtime) Add(nodes view.Nodes) error {
	for _, node := range nodes {
		switch c := node.(type) {
		case *view.ModelCall, *view.ToolCall:
			id := c.Base().ID
			if _, ok := r.pending[id]; ok {
				return fmt.Errorf("duplicate open call %s", id)
			}
			r.pending[id] = len(r.session.Nodes)
		case *view.Operation, *view.Input:
		default:
			return fmt.Errorf("unsupported PiG runtime observation %T", node)
		}
		r.session.Nodes = append(r.session.Nodes, node)
	}
	return nil
}

// Complete associates a provider or tool result by explicit call identity, never by
// time, turn number or the most recently observed call.
func (r *Runtime) Complete(id, finishedAt, status string, response *common.CallResponse, evidence ...view.SourceRef) error {
	i, ok := r.pending[id]
	if !ok {
		return fmt.Errorf("no open call %s", id)
	}
	node := r.session.Nodes[i]
	switch c := node.(type) {
	case *view.ModelCall:
		c.Response = response
	case *view.ToolCall:
		c.Response = response
	}
	b := node.Base()
	b.FinishedAt, b.Status = finishedAt, status
	b.Evidence = append(b.Evidence, evidence...)
	delete(r.pending, id)
	return nil
}

// +spec=`End of observation does not establish a successful invocation.`
func (r *Runtime) Finish() (view.SessionView, error) {
	for i, n := range r.session.Nodes {
		if j, ok := r.pending[n.Base().ID]; ok && i == j {
			n.Base().Status = "unknown"
			r.session.Issues = append(r.session.Issues, "node "+n.Base().ID+": completion not observed")
		}
	}
	result := r.session
	*r = Runtime{}
	return result, result.Validate()
}
