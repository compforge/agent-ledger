package observation

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/compforge/agent-ledger/go/common"
	view "github.com/compforge/agent-ledger/go/observation"
)

const header = `{"type":"session","version":3,"id":"s"}` + "\n"

// +case=`Sibling branches reuse a tool ID. Only a result establishes execution.`
func TestBranchEvidence(t *testing.T) {
	v, err := ReadSessionView(strings.NewReader(header + `{"type":"message","id":"u","parentId":null,"message":{"role":"user","content":"test"}}
{"type":"message","id":"a","parentId":"u","message":{"role":"assistant","model":"asked","responseModel":"served","stopReason":"toolUse","usage":{"input":0},"content":[{"type":"toolCall","id":"x","name":"read","arguments":{"path":"one"}}]}}
{"type":"message","id":"b","parentId":"u","message":{"role":"assistant","stopReason":"aborted","content":[{"type":"toolCall","id":"x","name":"write","arguments":{}}]}}
{"type":"custom","id":"c","parentId":"a","data":{"unknown":true}}
{"type":"message","id":"t","parentId":"c","message":{"role":"toolResult","toolCallId":"x","toolName":"read","isError":true,"content":[]}}`))
	if err != nil || len(v.Nodes) != 5 || len(v.Issues) != 2 || v.Session.ID != "s" {
		t.Fatal(err, v)
	}
	model := v.Nodes[1].(*view.ModelCall)
	if model.Request != nil || model.Response.Model.ID != "served" || *model.Response.Usage.InputTokens != 0 || model.Response.Usage.OutputTokens != nil || v.Nodes[2].Base().Status != "cancelled" {
		t.Fatal(model)
	}
	tool := v.Nodes[4].(*view.ToolCall)
	if tool.ModelCallID != "a" || tool.Request.ToolName != "read" || string(tool.Request.Input) != `{"path":"one"}` || tool.Status != "failed" {
		t.Fatal(tool)
	}
	data, err := json.Marshal(v)
	if err != nil || !strings.Contains(string(data), `"unknown":true`) {
		t.Fatal(err, string(data))
	}
}

func TestBrokenTree(t *testing.T) {
	line := `{"type":"message","id":"a","parentId":"absent","message":{"role":"toolResult","toolCallId":"x","toolName":"read"}}` + "\n"
	v, err := ReadSessionView(strings.NewReader(header + line))
	if err != nil || len(v.Issues) != 2 || v.Nodes[0].(*view.ToolCall).Request != nil {
		t.Fatal(err, v)
	}
	for _, bad := range []string{"", header + line + line, header + header, header + "{", line} {
		if _, err := ReadSessionView(strings.NewReader(bad)); err == nil {
			t.Fatal(bad)
		}
	}
}

func TestRuntimeOverlappingCalls(t *testing.T) {
	r := NewRuntime("one")
	m := &view.ModelCall{Node: view.Node{ID: "model"}, Request: &common.CallRequest{Input: json.RawMessage(`{"messages":[]}`)}}
	tool := &view.ToolCall{Node: view.Node{ID: "tool"}, ToolCallID: "c"}
	if err := r.Add(view.Nodes{m, tool}); err != nil {
		t.Fatal(err)
	}
	if err := r.Complete("tool", "", "completed", &common.CallResponse{Output: json.RawMessage("true")}); err != nil {
		t.Fatal(err)
	}
	if err := r.Complete("tool", "", "completed", nil); err == nil {
		t.Fatal("duplicate terminal")
	}
	v, err := r.Finish()
	if err != nil || v.Session.Source != "pig" || len(v.Issues) != 1 || m.Status != "unknown" || m.Response != nil || tool.Status != "completed" || string(tool.Response.Output) != "true" {
		t.Fatal(err, v)
	}
}

func TestEmbeddedToolBoundaries(t *testing.T) {
	r := NewRuntime("s")
	if err := r.Add(view.Nodes{(*view.ToolCall)(nil)}); err == nil {
		t.Fatal("accepted nil")
	}
	var event ToolEvent
	if err := json.Unmarshal([]byte(`{"type":"tool_execution_start","toolCallId":"c","toolName":"read","args":{"file":"a"}}`), &event); err != nil {
		t.Fatal(err)
	}
	if err := r.ObserveTool(view.Node{ID: "run/c"}, event); err != nil {
		t.Fatal(err)
	}
	if err := r.ObserveTool(view.Node{ID: "run/c"}, ToolEvent{Type: "tool_execution_end", ToolCallID: "other"}); err == nil {
		t.Fatal("accepted mismatched tool result")
	}
	if err := r.ObserveTool(view.Node{ID: "run/c"}, ToolEvent{Type: "tool_execution_end", ToolCallID: "c", IsError: true, Result: json.RawMessage(`"missing"`)}); err != nil {
		t.Fatal(err)
	}
	v, err := r.Finish()
	if err != nil || len(v.Nodes) != 1 || v.Nodes[0].Base().Status != "failed" {
		t.Fatal(v, err)
	}

	tool := v.Nodes[0].(*view.ToolCall)
	if tool.Name != "read" || tool.ToolCallID != "c" || tool.Request.ToolName != "read" || string(tool.Request.Input) != `{"file":"a"}` || string(tool.Response.Output) != `"missing"` {
		t.Fatal(tool)
	}
}

func TestCompletedModelEvidence(t *testing.T) {
	r := NewRuntime("s")
	start := view.SourceRef{Source: "pig", ID: "1"}
	end := view.SourceRef{Source: "pig", ID: "2"}
	model := &view.ModelCall{Node: view.Node{ID: "r/m", Evidence: []view.SourceRef{start}}}
	if err := r.Add(view.Nodes{model}); err != nil {
		t.Fatal(err)
	}
	at := "2026-01-01T00:00:01Z"
	reply := &common.CallResponse{Output: json.RawMessage(`"answer"`)}
	if err := r.Complete(model.ID, at, "completed", reply, end); err != nil {
		t.Fatal(err)
	}
	v, err := r.Finish()
	if err != nil || len(v.Issues) > 0 || model.Status != "completed" || model.Response != reply || model.FinishedAt != at || len(model.Evidence) != 2 || model.Evidence[1] != end {
		t.Fatal(model, err)
	}
	if err := r.Add(view.Nodes{model}); err == nil {
		t.Fatal("accepted late model start")
	}
}
