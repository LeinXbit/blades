package jsonl

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/go-kratos/blades"
	"github.com/go-kratos/blades/content"
	"github.com/go-kratos/blades/event"
	"github.com/go-kratos/blades/model"
	"github.com/go-kratos/blades/session"
	"github.com/go-kratos/blades/tests/dummyprovider"
)

// Every built-in part kind must survive a write/replay cycle; a lossy codec
// would silently corrupt restored history.
func TestAllPartKindsRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	store, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := store.Open("s-parts")
	if err != nil {
		t.Fatal(err)
	}

	want := []content.Part{
		content.Text{Text: "hello"},
		content.Thinking{Text: "reasoning", Signature: []byte("sig")},
		content.FilePart{URI: "file:///a.pdf", MIME: "application/pdf", Filename: "a.pdf"},
		content.FileRefPart{ID: "file-123", MIME: "image/png"},
		content.DataPart{Bytes: []byte{1, 2, 3}, MIME: "application/octet-stream", Filename: "b.bin"},
		content.ToolUse{ID: "call-1", Name: "calc", Input: json.RawMessage(`{"a":1}`)},
		content.ToolResult{ID: "call-1", Name: "calc", IsError: true, Parts: []content.Part{
			content.Text{Text: "boom"},
			content.ToolResult{ID: "nested", Name: "inner", Parts: []content.Part{content.Text{Text: "deep"}}},
		}},
	}

	if err := sess.Append(ctx, &model.Message{
		Role:     model.RoleAssistant,
		Parts:    want,
		Metadata: model.MessageMetadata{Provider: "dummy", API: "chat", Model: "m1"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	sess2, err := reopened.Open("s-parts")
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()

	msgs, err := sess2.Messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatalf("messages = %d, want 1", len(msgs))
	}
	if msgs[0].Role != model.RoleAssistant {
		t.Fatalf("role = %q, want assistant", msgs[0].Role)
	}
	if msgs[0].Metadata.Model != "m1" {
		t.Fatalf("metadata lost: %+v", msgs[0].Metadata)
	}
	if !reflect.DeepEqual(msgs[0].Parts, want) {
		t.Fatalf("parts mismatch\n got: %#v\nwant: %#v", msgs[0].Parts, want)
	}
}

// AppendUser merges instead of appending, must keep the trailing role, and must
// not drop provider metadata.
func TestAppendUserMergesIntoTrailingMessage(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	store, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := store.Open("s-merge")
	if err != nil {
		t.Fatal(err)
	}
	if err := sess.Append(ctx,
		&model.Message{Role: model.RoleUser, Parts: []content.Part{content.Text{Text: "q"}}},
		&model.Message{
			Role:     model.RoleTool,
			Parts:    []content.Part{content.Text{Text: "tool out"}},
			Metadata: model.MessageMetadata{Model: "m1"},
		},
	); err != nil {
		t.Fatal(err)
	}
	if err := sess.AppendUser(ctx, content.Text{Text: "steer"}); err != nil {
		t.Fatal(err)
	}
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}

	store2, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	sess2, err := store2.Open("s-merge")
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()

	msgs, err := sess2.Messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 {
		t.Fatalf("messages = %d, want 2 (a merge must not append a message)", len(msgs))
	}
	last := msgs[1]
	if last.Role != model.RoleTool {
		t.Fatalf("merged role = %q, want tool", last.Role)
	}
	if got := content.TextFromParts(last.Parts); got != "tool outsteer" {
		t.Fatalf("merged text = %q", got)
	}
	if last.Metadata.Model != "m1" {
		t.Fatalf("metadata dropped on merge: %+v", last.Metadata)
	}
}

// State carries compaction offsets, so it must survive a restart and honour
// last-write-wins replay.
func TestStateSurvivesRestart(t *testing.T) {
	dir := t.TempDir()

	store, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := store.Open("s-state")
	if err != nil {
		t.Fatal(err)
	}
	sess.SetState("__compact_summary_offset__", 42)
	sess.SetState("__compact_summary_offset__", 43)
	sess.SetState("note", map[string]any{"k": "v"})
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}

	store2, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	sess2, err := store2.Open("s-state")
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()

	state := sess2.State()
	if got := state["__compact_summary_offset__"]; got != float64(43) {
		t.Fatalf("offset = %#v, want 43", got)
	}
	note, ok := state["note"].(map[string]any)
	if !ok || note["k"] != "v" {
		t.Fatalf("note = %#v", state["note"])
	}
}

// The end-to-end contract: run an Agent, drop the store, reopen, history is intact.
func TestAgentRunPersistsAcrossRestart(t *testing.T) {
	dir := t.TempDir()

	store, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := store.Open("chat-1")
	if err != nil {
		t.Fatal(err)
	}
	ctx := session.NewContext(context.Background(), sess)

	agent, err := blades.NewAgent("assistant",
		blades.WithModel(dummyprovider.New(dummyprovider.TextResponse("the answer"))),
	)
	if err != nil {
		t.Fatal(err)
	}
	result, err := blades.NewRunner(agent).Run(ctx, event.NewPrompt("question"))
	if err != nil {
		t.Fatal(err)
	}
	if got := result.Text(); got != "the answer" {
		t.Fatalf("result = %q", got)
	}
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}

	store2, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	sess2, err := store2.Open("chat-1")
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()

	msgs, err := sess2.Messages(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 {
		t.Fatalf("persisted messages = %d, want 2", len(msgs))
	}
	if msgs[0].Role != model.RoleUser || content.TextFromParts(msgs[0].Parts) != "question" {
		t.Fatalf("user message lost: %#v", msgs[0])
	}
	if msgs[1].Role != model.RoleAssistant || content.TextFromParts(msgs[1].Parts) != "the answer" {
		t.Fatalf("assistant message lost: %#v", msgs[1])
	}
}

// Session IDs become file names, so path traversal must be rejected.
func TestOpenRejectsInvalidID(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"", "../escape", "a/b", "."} {
		if _, err := store.Open(id); err == nil {
			t.Fatalf("Open(%q) = nil error, want rejection", id)
		}
	}
}
