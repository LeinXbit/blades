package jsonl

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
type Store struct {
	dir  string
	sync bool
}

// Option configures a Store.
type Option func(*Store)

// WithSync flushes every record to stable storage before Append returns.
//
// It is off by default: one fsync per message costs real throughput, and a
// caller that can replay the lost turn is usually fine with losing the last
// record when the machine dies. Turn it on when the session log is the only
// copy of the conversation.
func WithSync(on bool) Option {
	return func(s *Store) { s.sync = on }
}

// NewStore creates the directory if needed and returns a Store rooted at it.
func NewStore(dir string, opts ...Option) (*Store, error) {
	if dir == "" {
		return nil, errors.New("jsonl: store directory is required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("jsonl: create store dir: %w", err)
	}
	s := &Store{dir: dir}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// Open returns the session for id, replaying its log when the file already
// exists. A new file is created and initialized on first use.
//
// Open does not lock the file: a store directory must have a single writer
// process. A reader that replays while a writer is appending can observe a
// half-written trailing record; that fragment is dropped and the file is
// truncated back to the last complete record, because a record is only ever
// written whole and an unparseable tail was never acknowledged to a caller.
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
		sync:     s.sync,
		metadata: make(map[string]any),
		state:    make(map[string]any),
	}
	var repair replayRepair
	size := int64(0)
	if !isNew {
		size = info.Size()
	}
	if size > 0 {
		repair, err = sess.load()
		if err != nil {
			return nil, err
		}
		if repair.dropped {
			// Cut the torn tail off before appending again; otherwise the next
			// record would be concatenated onto it and poison every later replay.
			if err := os.Truncate(path, repair.truncateTo); err != nil {
				return nil, fmt.Errorf("jsonl: trim torn tail: %w", err)
			}
			size = repair.truncateTo
		}
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("jsonl: open session file: %w", err)
	}
	sess.file = file

	// A complete record that happens to be the last one and lacks its newline
	// must be terminated, or the next append lands on the same line.
	if repair.newline {
		if _, err := file.Write([]byte("\n")); err != nil {
			file.Close()
			return nil, fmt.Errorf("jsonl: terminate last record: %w", err)
		}
	}

	// Persist the ID so a session opened with metadata can be recovered later.
	if size == 0 {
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
	sync     bool
	file     *os.File
	metadata map[string]any
	state    map[string]any
	messages []*model.Message
}

// replayRepair describes what load had to fix up on disk.
type replayRepair struct {
	// dropped reports that the file ended with an unparseable fragment, which
	// was left out of the restored history.
	dropped bool
	// truncateTo is the offset just past the last complete record; the file is
	// cut back to it when dropped is true.
	truncateTo int64
	// newline reports that the final record parsed but had no terminating
	// newline, so one has to be written before appending again.
	newline bool
}

// errRecordTooLong mirrors the bufio.Scanner limit: one record must fit in
// maxRecordSize.
var errRecordTooLong = errors.New("jsonl: record exceeds max size")

// readRecordLine returns the next line, newline included when there is one, and
// keeps the size bound the scanner used to enforce. io.EOF is returned together
// with a final unterminated fragment.
func readRecordLine(r *bufio.Reader) ([]byte, error) {
	var buf []byte
	for {
		chunk, err := r.ReadSlice('\n')
		if len(buf)+len(chunk) > maxRecordSize {
			return nil, errRecordTooLong
		}
		buf = append(buf, chunk...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return buf, err
	}
}

// load replays the log. A record is always written whole and newline-terminated,
// so the only way to find an unparseable fragment is a crash (or a concurrent
// reader) in the middle of a write: that fragment is reported for truncation
// instead of failing the open. Anything unparseable in the middle of the file is
// real corruption and stays an error.
func (s *Session) load() (replayRepair, error) {
	var repair replayRepair

	file, err := os.Open(s.path)
	if err != nil {
		return repair, fmt.Errorf("jsonl: open for replay: %w", err)
	}
	defer file.Close()

	r := bufio.NewReaderSize(file, 64*1024)

	var offset int64
	line := 0
	for {
		raw, readErr := readRecordLine(r)
		if len(raw) > 0 {
			line++
			terminated := raw[len(raw)-1] == '\n'
			body := bytes.TrimSpace(raw)

			if len(body) == 0 {
				if terminated {
					offset += int64(len(raw))
				}
			} else {
				var rec record
				if uerr := json.Unmarshal(body, &rec); uerr != nil {
					if !terminated && errors.Is(readErr, io.EOF) {
						repair.dropped = true
						repair.truncateTo = offset
						return repair, nil
					}
					return repair, fmt.Errorf("jsonl: replay line %d: %w", line, uerr)
				}
				if aerr := s.apply(rec); aerr != nil {
					return repair, fmt.Errorf("jsonl: replay line %d: %w", line, aerr)
				}
				if terminated {
					offset += int64(len(raw))
				}
			}
			if !terminated {
				repair.newline = true
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return repair, nil
			}
			return repair, fmt.Errorf("jsonl: replay: %w", readErr)
		}
	}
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

// write appends one record. WithSync makes it durable before returning.
func (s *Session) write(rec record) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("jsonl: encode record: %w", err)
	}
	data = append(data, '\n')
	if _, err := s.file.Write(data); err != nil {
		return fmt.Errorf("jsonl: append record: %w", err)
	}
	if s.sync {
		if err := s.file.Sync(); err != nil {
			return fmt.Errorf("jsonl: sync record: %w", err)
		}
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
