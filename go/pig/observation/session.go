// Package observation projects PiG coding sessions and embedded agent loop calls.
// No PiG runtime, provider credentials or Ledger store are needed for replay.
package observation

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"

	"github.com/compforge/agent-ledger/go/common"
	view "github.com/compforge/agent-ledger/go/observation"
)

type entry struct {
	ID        string
	Type      string
	Version   int
	ParentID  *string
	Timestamp string
	Message   json.RawMessage
}
type proposal struct {
	Type, ID, Name string
	Arguments      json.RawMessage
}
type message struct {
	Role, Model, Provider, ResponseModel, ResponseID, StopReason, ErrorMessage string
	ToolCallID, ToolName                                                       string
	IsError                                                                    bool
	Content                                                                    json.RawMessage
	Usage                                                                      *struct{ Input, Output, CacheRead, CacheWrite, TotalTokens *int64 }
}
type ancestor struct {
	parent *ancestor
	model  *view.ModelCall
	calls  []proposal
}

// ReadSessionView reads a PiG v3 coding session in append order. Each entry
// retains its native parent, including branches outside the active leaf.
// +spec=`A proposal is not a tool execution. Resolve each result on its own ancestor chain only.`
// +link=docs/observation.md
func ReadSessionView(r io.Reader) (view.SessionView, error) {
	out := view.SessionView{SchemaVersion: view.SessionSchemaVersion, Nodes: view.Nodes{}}
	tree := map[string]*ancestor{}
	err := lines(r, func(line []byte, n int) error {
		var e entry
		if err := json.Unmarshal(line, &e); err != nil {
			return err
		}
		if e.ID == "" || e.Type == "" {
			return fmt.Errorf("missing entry id or type")
		}
		if n == 1 {
			if e.Type != "session" || e.Version != 3 {
				return fmt.Errorf("expected PiG session v3")
			}
			out.Session = common.SessionRef{Source: "pi", ID: e.ID}
			out.Attributes = map[string]any{"metadata": json.RawMessage(line)}
			return nil
		}
		if e.Type == "session" || tree[e.ID] != nil {
			return fmt.Errorf("unexpected or repeated entry %s", e.ID)
		}
		a := &ancestor{}
		if e.ParentID != nil {
			a.parent = tree[*e.ParentID]
			if a.parent == nil {
				out.Issues = append(out.Issues, fmt.Sprintf("entry %s: parent %s not observed", e.ID, *e.ParentID))
			}
		}
		tree[e.ID] = a
		b := view.Node{ID: e.ID, Evidence: []view.SourceRef{{Source: "pi", ID: e.ID}}, Attributes: map[string]any{"parent_id": e.ParentID, "entry_type": e.Type}}
		op := func(name string, data json.RawMessage) {
			b.StartedAt = e.Timestamp
			out.Nodes = append(out.Nodes, &view.Operation{Node: b, Operation: "pi." + name, Data: data})
		}
		if e.Type != "message" {
			op(e.Type, line)
			return nil
		}
		var m message
		if err := json.Unmarshal(e.Message, &m); err != nil {
			return err
		}
		switch m.Role {
		case "user":
			b.StartedAt = e.Timestamp
			out.Nodes = append(out.Nodes, &view.Input{Node: b, Content: e.Message})
		case "assistant":
			b.FinishedAt = e.Timestamp
			b.Status = "completed"
			if m.StopReason == "error" {
				b.Status = "failed"
			} else if m.StopReason == "aborted" {
				b.Status = "cancelled"
			} else if m.StopReason == "" {
				b.Status = "unknown"
			}
			if m.Model != "" {
				b.Attributes["requested_model"] = common.Model{ID: m.Model, Provider: m.Provider}
			}
			response := &common.CallResponse{Output: e.Message, FinishReason: m.StopReason, ProviderRequestID: m.ResponseID}
			if m.ResponseModel != "" {
				response.Model = &common.Model{ID: m.ResponseModel, Provider: m.Provider}
			}
			if u := m.Usage; u != nil {
				response.Usage = &common.Usage{InputTokens: u.Input, OutputTokens: u.Output, CacheReadInputTokens: u.CacheRead, CacheWriteInputTokens: u.CacheWrite, TotalTokens: u.TotalTokens}
			}
			if m.ErrorMessage != "" {
				response.Error = &common.CallError{Type: m.StopReason, Message: m.ErrorMessage}
			}
			if len(m.Content) > 0 {
				if err := json.Unmarshal(m.Content, &a.calls); err != nil {
					return err
				}
			}
			a.model = &view.ModelCall{Node: b, Response: response}
			out.Nodes = append(out.Nodes, a.model)
			out.Issues = append(out.Issues, "node "+e.ID+": exact model request not recorded in Pi session")
		case "toolResult":
			b.Name, b.FinishedAt, b.Status = m.ToolName, e.Timestamp, "completed"
			if m.IsError {
				b.Status = "failed"
			}
			tool := &view.ToolCall{Node: b, ToolCallID: m.ToolCallID, Response: &common.CallResponse{Output: e.Message}}
			for p := a.parent; p != nil && tool.Request == nil; p = p.parent {
				for _, c := range p.calls {
					if c.Type == "toolCall" && c.ID != "" && c.ID == m.ToolCallID {
						tool.Request = &common.CallRequest{ToolName: c.Name, Input: c.Arguments}
						tool.ModelCallID = p.model.ID
						break
					}
				}
			}
			if tool.Request == nil {
				out.Issues = append(out.Issues, "node "+e.ID+": tool request not observed")
			}
			out.Nodes = append(out.Nodes, tool)
		case "":
			return fmt.Errorf("message missing role")
		default:
			op("message."+m.Role, e.Message)
		}
		return nil
	})
	if err != nil {
		return out, err
	}
	return out, out.Validate()
}

func lines(r io.Reader, consume func([]byte, int) error) error {
	reader := bufio.NewReader(r)
	for n := 1; ; n++ {
		line, err := reader.ReadBytes('\n')
		if err != nil && err != io.EOF {
			return err
		}
		if len(line) > 0 {
			if e := consume(line, n); e != nil {
				return fmt.Errorf("line %d: %w", n, e)
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}
