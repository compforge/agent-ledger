package observation

import (
	"fmt"
	"reflect"

	"github.com/compforge/agent-ledger/go/common"
)

// Builder assembles one session in source order from observed inputs, operations
// and overlapping calls. The producer owns the source namespace, call IDs,
// serialization across callbacks and the interpretation of framework events.
type Builder struct {
	session SessionView
	pending map[string]int
	ids     map[string]bool
}

func NewBuilder(session common.SessionRef) *Builder {
	return &Builder{session: SessionView{Session: session, SchemaVersion: SessionSchemaVersion, Nodes: Nodes{}}, pending: map[string]int{}, ids: map[string]bool{}}
}

// Add accepts fully observed inputs/operations or the start of a call.
// Start nodes must carry a session-unique ID, including on retries.
func (r *Builder) Add(nodes Nodes) error {
	if r.pending == nil {
		return fmt.Errorf("builder is closed")
	}
	seen := map[string]bool{}
	for _, n := range nodes {
		switch n.(type) {
		case *ModelCall, *ToolCall, *Input, *Operation:
			if reflect.ValueOf(n).IsNil() {
				return fmt.Errorf("nil observation")
			}
		default:
			return fmt.Errorf("unsupported runtime observation %T", n)
		}
		id := n.Base().ID
		if id == "" || seen[id] || r.ids[id] {
			return fmt.Errorf("missing or duplicate observation id %q", id)
		}
		seen[id] = true
	}
	for _, n := range nodes {
		id := n.Base().ID
		r.ids[id] = true
		switch n.(type) {
		case *ModelCall, *ToolCall:
			r.pending[id] = len(r.session.Nodes)
		}
		r.session.Nodes = append(r.session.Nodes, n)
	}
	return nil
}

// Complete associates a provider or tool result by explicit call identity, never by
// time, turn number or the most recently observed call.
func (r *Builder) Complete(id, finishedAt, status string, response *common.CallResponse, evidence ...SourceRef) error {
	i, ok := r.pending[id]
	if !ok {
		return fmt.Errorf("no open call %s", id)
	}
	node := r.session.Nodes[i]
	switch c := node.(type) {
	case *ModelCall:
		c.Response = response
	case *ToolCall:
		c.Response = response
	}
	b := node.Base()
	b.FinishedAt, b.Status = finishedAt, status
	b.Evidence = append(b.Evidence, evidence...)
	delete(r.pending, id)
	return nil
}

// +spec=`End of observation does not establish a successful invocation.`
func (r *Builder) Finish() (SessionView, error) {
	for i, n := range r.session.Nodes {
		if j, ok := r.pending[n.Base().ID]; ok && i == j {
			n.Base().Status = "unknown"
			r.session.Issues = append(r.session.Issues, "node "+n.Base().ID+": completion not observed")
		}
	}
	result := r.session
	*r = Builder{}
	return result, result.Validate()
}
