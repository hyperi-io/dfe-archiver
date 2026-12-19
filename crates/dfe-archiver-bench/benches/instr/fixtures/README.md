# benches/instr fixtures

The records the `instr` bench feeds the archiver, and the destinations each arm must make from them.

| File | What it holds |
|---|---|
| `w1/events.ndjson` | 8 JSON audit events, one a line, across 4 orgs and 5 event types, each with a user, a source address from the documentation range, a nested object and a message. |
| `w1/routed.txt` | The destination each event routes to on the topic `events`, with `_org_id` then `event_type` as the expression fields: `events/<org>/<event type>`. |

W2 compresses a block of these events cycled to 1,000 records, so it has no fixture of its own.

The expected files are written by hand from the router's rules, never from bench output, so a run that changes the result fails rather than resetting what it is checked against.

A codec's output size moves with its library version, so W2's digest is the block's length and setup round-trips each codec's output through the codec's own decompressor.
