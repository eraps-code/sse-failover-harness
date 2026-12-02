# SSE failover harness

Reproduces the case where an OpenAI-compatible upstream answers `200` with
`text/event-stream`, sends keepalive comments while queueing, and only then reports
failure as the first data event.

It measures what each commit strategy actually costs: how many attempts, how long
until the decision, what text reached the client, and whether the error surfaced.

```
node harness.mjs
```

Node 22, no dependencies, binds `127.0.0.1` only, no model calls.

## What it shows

| first model | strategy | attempts | text | outcome |
|---|---|---|---|---|
| error first | `!res.ok` only | 1 | "" | error arrives late, no failover |
| error first | peek first `data:` | 2 | Hello world | correct |
| error first | peek first content | 2 | Hello world | correct |
| role-only then error | `!res.ok` only | 1 | "" | no failover |
| role-only then error | peek first `data:` | 1 | "" | committed on the role delta |
| role-only then error | peek first content | 2 | Hello world | correct |
| silent after keepalives | `!res.ok` only | 1 | "" | hangs |
| silent after keepalives | peek first `data:` | 1 | "" | hangs, peek never fires |
| silent after keepalives | peek first content | 2 | Hello world | correct, TTFT deadline |
| healthy | all three | 1 | Hello world | - |

Two findings that the usual "peek the first data line" advice misses:

1. A role-only delta (`{"choices":[{"delta":{"role":"assistant"}}]}`) is not a
   commitment. Gating on it commits to a model that can still fail one event later.
2. Peeking only covers "data arrives and it is an error". When nothing ever arrives
   the peek loop waits forever, so the per-attempt budget must be time to first
   **content**, not time to first data.

Writing the stream in 7-byte fragments changes nothing for a client that buffers
lines, so read-boundary bugs only affect clients that parse each `read()`.

See `result.txt` for the raw matrix.
