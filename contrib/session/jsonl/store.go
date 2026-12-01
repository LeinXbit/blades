package jsonl

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sync"

	"github.com/go-kratos/blades/content"
	"github.com/go-kratos/blades/model"
)

// Record types. The log is append-only: no record is ever rewritten.
//
//	meta   written once when the session is created (id + metadata)
//	msg    one complete message
//	merge  AppendUser semantics are "merge into the trailing message"; storing
//	       that as its own record keeps the file append-only instead of
//	       rewriting the previous line
//	state  a SetState delta, last value per key wins on replay
const (
	recordMeta  = "meta"
	recordMsg   = "msg"
	recordMerge = "merge"
	recordState = "state"
)

// maxRecordSize bounds a single JSONL line. Multimodal DataParts can be large,
// so the bufio.Scanner default of 64KB is not enough.
const maxRecordSize = 16 * 1024 * 1024

type record struct {
	Type     string                 `json:"t"`
	ID       string                 `json:"id,omitempty"`
	Metadata map[string]any         `json:"metadata,omitempty"`
	Role     model.Role             `json:"role,omitempty"`
	Parts    []envelope             `json:"parts,omitempty"`
	Meta     *model.MessageMetadata `json:"meta,omitempty"`
	Key      string                 `json:"key,omitempty"`
	Value    json.RawMessage        `json:"value,omitempty"`
}

// validID keeps caller-supplied session IDs from escaping the store directory.
var validID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// Store manages one JSONL file per session inside a directory.
type Store struct{ dir string }

// NewStore creates the directory if needed and returns a Store rooted at it.
func NewStore(dir string) (*Store, error) {
	if dir == "" {
		return nil, errors.New("jsonl: store directory is required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("jsonl: create store dir: %w", err)
	}
	return &Store{dir: dir}, nil
}

// Open returns the session for id, replaying its log when the file already
// exists. A new file is created and initialized on first use.
//
// Open does not lock the file: a store directory must have a single writer
// process. Readers that replay concurrently with a writer may observe a
// truncated trailing record.
func (s *Store) Open(id string) (*Session, error) {
	if !validID.MatchString(id) {
		return nil, fmt.Errorf("jsonl: invalid session id %q", id)
	}
	path := filepath.Join(s.dir, id+".jsonl")

	info, err := os.Stat(path)
	isNew := errors.Is(err, os.ErrNotExist)
	if err != nil && !isNew {
		return nil, fmt.Errorf("jsonl: stat session file: %w", err)
	}

	sess := &Session{
		id:       id,
		path:     path,
		metadata: make(map[string]any),
		state:    make(map[string]any),
	}
	if !isNew && info.Size() > 0 {
		if err := sess.load(); err != nil {
			return nil, err
		}
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("jsonl: open session file: %w", err)
	}
	sess.file = file

	// Persist the ID so a session opened with metadata can be recovered later.
	if isNew || info.Size() == 0 {
		if err := sess.write(record{Type: recordMeta, ID: id, Metadata: sess.metadata}); err != nil {
			file.Close()
			return nil, err
		}
	}
	return sess, nil
}

// Exists reports whether id already has a log on disk. Callers that only need to
// read a session can use it to avoid creating an empty file for an unknown id.
func (s *Store) Exists(id string) (bool, error) {
	if !validID.MatchString(id) {
		return false, fmt.Errorf("jsonl: invalid session id %q", id)
	}
	_, err := os.Stat(filepath.Join(s.dir, id+".jsonl"))
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, fmt.Errorf("jsonl: stat session file: %w", err)
}

// Session is a session.Session backed by one append-only JSONL file.
type Session struct {
	mu       sync.RWMutex
	id       string
	path     string
	file     *os.File
	metadata map[string]any
	state    map[string]any
	messages []*model.Message
}

func (s *Session) load() error {
	file, err := os.Open(s.path)
	if err != nil {
		return fmt.Errorf("jsonl: open for replay: %w", err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), maxRecordSize)

	line := 0
	for scanner.Scan() {
		line++
		raw := scanner.Bytes()
		if len(raw) == 0 {
			continue
		}
		var rec record
		if err := json.Unmarshal(raw, &rec); err != nil {
			return fmt.Errorf("jsonl: replay line %d: %w", line, err)
		}
		if err := s.apply(rec); err != nil {
			return fmt.Errorf("jsonl: replay line %d: %w", line, err)
		}
	}
	return scanner.Err()
}

func (s *Session) apply(rec record) error {
	switch rec.Type {
	case recordMeta:
		if rec.ID != "" {
			s.id = rec.ID
		}
		for k, v := range rec.Metadata {
			s.metadata[k] = v
		}
	case recordMsg:
		parts, err := decodeParts(rec.Parts)
		if err != nil {
			return err
		}
		msg := &model.Message{Role: rec.Role, Parts: parts}
		if rec.Meta != nil {
			msg.Metadata = *rec.Meta
		}
		s.messages = append(s.messages, msg)
	case recordMerge:
		parts, err := decodeParts(rec.Parts)
		if err != nil {
			return err
		}
		s.messages = mergeIntoLast(s.messages, parts)
	case recordState:
		var value any
		if len(rec.Value) > 0 {
			if err := json.Unmarshal(rec.Value, &value); err != nil {
				return err
			}
		}
		s.state[rec.Key] = value
	}
	return nil
}

func (s *Session) write(rec record) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("jsonl: encode record: %w", err)
	}
	data = append(data, '\n')
	if _, err := s.file.Write(data); err != nil {
		return fmt.Errorf("jsonl: append record: %w", err)
	}
	return nil
}

// ID implements session.Session.
func (s *Session) ID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.id
}

// Metadata implements session.Session.
func (s *Session) Metadata() map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneMap(s.metadata)
}

// State implements session.Session.
func (s *Session) State() map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneMap(s.state)
}

// SetState implements session.Session.
//
// Only JSON-serializable values survive a restart. A value that cannot be
// encoded is kept in memory and skipped on disk; State is expected to carry
// small scalars and structs such as compaction offsets, not opaque handles.
func (s *Session) SetState(key string, value any) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.state[key] = value
	raw, err := json.Marshal(value)
	if err != nil {
		return
	}
	_ = s.write(record{Type: recordState, Key: key, Value: raw})
}

// Append implements session.Session. All messages are encoded and written
// before the in-memory view changes, so a failed write leaves the session
// consistent with the file instead of half-updated.
func (s *Session) Append(_ context.Context, msgs ...*model.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	records := make([]record, 0, len(msgs))
	for _, msg := range msgs {
		if msg == nil {
			continue
		}
		parts, err := encodeParts(msg.Parts)
		if err != nil {
			return err
		}
		meta := msg.Metadata
		records = append(records, record{Type: recordMsg, Role: msg.Role, Parts: parts, Meta: &meta})
	}
	for _, rec := range records {
		if err := s.write(rec); err != nil {
			return err
		}
	}
	for _, msg := range msgs {
		if msg == nil {
			continue
		}
		s.messages = append(s.messages, msg)
	}
	return nil
}

// AppendUser implements session.Session with the same merge rule as the
// in-memory session: content is merged into a trailing user or tool message,
// otherwise a new user message is appended.
func (s *Session) AppendUser(_ context.Context, parts ...content.Part) error {
	if len(parts) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	encoded, err := encodeParts(parts)
	if err != nil {
		return err
	}
	if err := s.write(record{Type: recordMerge, Parts: encoded}); err != nil {
		return err
	}
	s.messages = mergeIntoLast(s.messages, parts)
	return nil
}

// Messages implements session.Session.
func (s *Session) Messages(_ context.Context) ([]*model.Message, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]*model.Message, len(s.messages))
	copy(out, s.messages)
	return out, nil
}

// Close releases the underlying file handle.
func (s *Session) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

// mergeIntoLast mirrors session/inmemory.go: merge into a trailing user or tool
// message while keeping its role, and rebuild the message instead of mutating
// the Parts slice a caller may already hold. Metadata is carried over so
// provider attribution is not lost on merge.
func mergeIntoLast(msgs []*model.Message, parts []content.Part) []*model.Message {
	if n := len(msgs); n > 0 {
		if last := msgs[n-1]; last.Role == model.RoleUser || last.Role == model.RoleTool {
			merged := make([]content.Part, 0, len(last.Parts)+len(parts))
			merged = append(merged, last.Parts...)
			merged = append(merged, parts...)
			msgs[n-1] = &model.Message{Role: last.Role, Parts: merged, Metadata: last.Metadata}
			return msgs
		}
	}
	return append(msgs, &model.Message{Role: model.RoleUser, Parts: parts})
}

func cloneMap(src map[string]any) map[string]any {
	if len(src) == 0 {
		return nil
	}
	cp := make(map[string]any, len(src))
	for k, v := range src {
		cp[k] = v
	}
	return cp
}
