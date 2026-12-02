# JSONL Session Store

A file-backed `session.Session` that keeps one append-only JSONL log per
session, so a host that outlives a single request — an HTTP/SSE gateway, a
daemon, a CLI — can resume a conversation after a restart.

The core module keeps sessions in memory only and leaves persistence to the
application. This package is the reusable adapter for that gap; it adds no
dependency to the root module.

## Usage

```go
store, err := jsonl.NewStore("./sessions")
if err != nil {
    return err
}

sess, err := store.Open("chat-42")
if err != nil {
    return err
}
defer sess.Close()

ctx := session.NewContext(context.Background(), sess)
result, err := blades.NewRunner(agent).Run(ctx, event.NewPrompt("hello"))
```

After a restart, `Open` with the same ID replays the log and returns the full
history and state:

```go
sess, err := store.Open("chat-42") // history and State() are restored
```

## Design notes

- **Append-only.** No record is ever rewritten. `Append` writes a `msg` record,
  `SetState` writes a `state` delta (last value per key wins), and `AppendUser`
  writes a `merge` record that is applied to the trailing message on replay —
  its semantics are merge, not append, so a rewrite would break the log.
- **A part codec is required.** `content.Part` is an interface, so
  `json.Marshal(model.Message)` writes nothing useful for `Parts`. Every part is
  stored as `{kind, data}`; all seven built-in kinds round-trip, including the
  nested `Parts` of `content.ToolResult`. An unknown kind (a custom part) is an
  error rather than a silent drop.
- **Session IDs are file names.** IDs must match
  `[A-Za-z0-9][A-Za-z0-9._-]*`; anything else is rejected.
- **A torn tail is repaired, a gap in the middle is not.** A record is written
  whole and newline-terminated, so the only way to find an unparseable fragment
  is a crash (or a concurrent reader) during a write. `Open` drops that fragment,
  truncates the file back to the last complete record, and continues — the
  fragment was never acknowledged to a caller. An unparseable line *between*
  records is real damage and stays an error, because skipping it would silently
  drop an acknowledged message.

## Durability

`WithSync` trades throughput for durability: it `fsync`s after every record, so
`Append` does not return until the bytes are on disk.

```go
store, err := jsonl.NewStore("./sessions", jsonl.WithSync(true))
```

It is off by default. Without it a crash can lose the last few records; the log
still opens and replays correctly, which is what the tail repair above is for.

## Limitations

- **Single writer.** The store does not lock files. One process must own a
  store directory; concurrent writers will diverge.
- **No `fsync` unless enabled.** See `WithSync`.
- **16 MB per record.** One message line is capped by the replay reader.
- **`SetState` values must be JSON-serializable.** Values that cannot be encoded
  stay in memory only and are skipped on disk.
- **No listing or deletion.** `Store` intentionally exposes only `Open`; add a
  manager layer above it if a host needs to enumerate or remove sessions.
