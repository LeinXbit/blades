// Package jsonl implements a file-backed session.Session using an append-only
// JSONL log per session.
package jsonl

import (
	"encoding/json"
	"fmt"

	"github.com/go-kratos/blades/content"
)

// envelope is the persisted form of a content.Part: Kind restores the concrete
// Go type, Data is that type's own JSON encoding.
//
// A plain json.Marshal(model.Message) is not enough here: content.Part is an
// interface, so the encoder writes only the dynamic value's fields and the
// decoder has nowhere to recover the concrete type from. Persisting the kind
// explicitly is what makes history round-trip.
type envelope struct {
	Kind content.Kind    `json:"kind"`
	Data json.RawMessage `json:"data"`
}

// encodeParts converts parts into envelopes. An unknown kind (an application's
// own Part implementation) is an error rather than a silent drop: losing part of
// a conversation is worse than failing loudly.
func encodeParts(parts []content.Part) ([]envelope, error) {
	if len(parts) == 0 {
		return nil, nil
	}
	out := make([]envelope, 0, len(parts))
	for _, part := range parts {
		env, err := encodePart(part)
		if err != nil {
			return nil, err
		}
		out = append(out, env)
	}
	return out, nil
}

func encodePart(part content.Part) (envelope, error) {
	if part == nil {
		return envelope{}, fmt.Errorf("jsonl: nil content part")
	}
	switch v := part.(type) {
	case content.Text:
		return marshal(content.KindText, v)
	case content.Thinking:
		return marshal(content.KindThinking, v)
	case content.FilePart:
		return marshal(content.KindFile, v)
	case content.FileRefPart:
		return marshal(content.KindFileRef, v)
	case content.DataPart:
		return marshal(content.KindData, v)
	case content.ToolUse:
		return marshal(content.KindToolUse, v)
	case content.ToolResult:
		// ToolResult nests another Parts slice, so it needs its own record shape.
		inner, err := encodeParts(v.Parts)
		if err != nil {
			return envelope{}, err
		}
		return marshal(content.KindToolResult, toolResultRecord{
			ID:      v.ID,
			Name:    v.Name,
			Parts:   inner,
			IsError: v.IsError,
		})
	default:
		return envelope{}, fmt.Errorf("jsonl: unsupported content part kind %q", part.ContentKind())
	}
}

type toolResultRecord struct {
	ID      string     `json:"id"`
	Name    string     `json:"name"`
	Parts   []envelope `json:"parts,omitempty"`
	IsError bool       `json:"is_error,omitempty"`
}

func marshal[T any](kind content.Kind, v T) (envelope, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return envelope{}, fmt.Errorf("jsonl: encode %s part: %w", kind, err)
	}
	return envelope{Kind: kind, Data: data}, nil
}

func decodeParts(envs []envelope) ([]content.Part, error) {
	if len(envs) == 0 {
		return nil, nil
	}
	out := make([]content.Part, 0, len(envs))
	for _, env := range envs {
		part, err := decodePart(env)
		if err != nil {
			return nil, err
		}
		out = append(out, part)
	}
	return out, nil
}

func decodePart(env envelope) (content.Part, error) {
	switch env.Kind {
	case content.KindText:
		var v content.Text
		return v, json.Unmarshal(env.Data, &v)
	case content.KindThinking:
		var v content.Thinking
		return v, json.Unmarshal(env.Data, &v)
	case content.KindFile:
		var v content.FilePart
		return v, json.Unmarshal(env.Data, &v)
	case content.KindFileRef:
		var v content.FileRefPart
		return v, json.Unmarshal(env.Data, &v)
	case content.KindData:
		var v content.DataPart
		return v, json.Unmarshal(env.Data, &v)
	case content.KindToolUse:
		var v content.ToolUse
		return v, json.Unmarshal(env.Data, &v)
	case content.KindToolResult:
		var rec toolResultRecord
		if err := json.Unmarshal(env.Data, &rec); err != nil {
			return nil, err
		}
		inner, err := decodeParts(rec.Parts)
		if err != nil {
			return nil, err
		}
		return content.ToolResult{ID: rec.ID, Name: rec.Name, Parts: inner, IsError: rec.IsError}, nil
	default:
		return nil, fmt.Errorf("jsonl: unsupported content part kind %q", env.Kind)
	}
}
