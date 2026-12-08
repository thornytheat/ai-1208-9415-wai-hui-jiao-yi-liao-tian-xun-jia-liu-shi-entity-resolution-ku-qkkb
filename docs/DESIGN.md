# System Design: fx-rfq-stream

## 1. Streaming Dataflow

Incoming trader chat streams are processed strictly from raw bytes to durable blotter rows along an acyclic eight-module pipeline:

```text
raw bytes
  -> chat_intake      (bounded desk byte queue, sequence dedup, backpressure)
  -> chunk_utf        (incremental UTF-8/BOM/CRLF decoding, exact byte/char spans)
  -> quote_lexer      (character FSM tokenizer preserving cross-chunk numbers & pairs)
  -> rfq_fsm          (turn assembly, NEW/AMEND/CANCEL, bounded line/nesting caps)
  -> notional_guard   (full-intent Decimal validation against active pair-spec version)
       |-> accepted    -> desk_blotter     (SQLite WAL idempotent commit + checkpoint)
       |-> quarantined -> ambiguous_quotes (bounded quarantine store + resync anchor)
                                           + desk_blotter quarantine log
```

`cut_tester` exercises the inner parsing and validation chain (`chunk_utf` -> `quote_lexer` -> `rfq_fsm` -> `notional_guard` -> `ambiguous_quotes` -> `desk_blotter`) under multiple deterministic and randomized byte partition profiles to verify chunk-boundary invariance.

## 2. Module Boundaries and Dependency DAG

Every domain package exposes public interfaces exclusively via `__init__.py`, `contracts.py`, and `service.py`:

- Layer 0: `chat_intake`, `chunk_utf`, `desk_blotter`
- Layer 1: `quote_lexer` (depends on `chunk_utf.contracts`), `ambiguous_quotes` (depends on `desk_blotter.contracts`)
- Layer 2: `rfq_fsm` (depends on `quote_lexer.contracts`, `desk_blotter.contracts`)
- Layer 3: `notional_guard` (depends on `rfq_fsm.contracts`, `desk_blotter.contracts`, `ambiguous_quotes.contracts`)
- Layer 4: `cut_tester` (depends on public services of Layers 0-3)
- Coordinator: `pipeline.py`, `cli.py`, `server.py`

No cyclic imports exist across any pair of modules.

## 3. Cross-Chunk Token Equivalence

To prevent split commas (`1,` + `250,000.50`), split decimals (`1,250,000` + `.50`), split shorthand units (`2.5` + ` mio`), or split pairs (`EUR/` + `USD`) from corrupting parsed intent:

1. `chunk_utf` buffers incomplete UTF-8 lead/continuation bytes inside an incremental decoder and only strips UTF-8 BOM at stream byte offset 0. A trailing `\r` is held across chunk boundaries so `\r\n` split across packets produces a single newline token and accurate line count.
2. `quote_lexer` operates on a character state machine rather than chunk-local regexes. Numeric tokens remain open while digits, commas, decimal points, or attached unit letters (`k`, `m`, `mio`, `bn`, `bio`) can still arrive. A trailing comma or decimal point waits for the next byte; when a non-numeric delimiter or EOF arrives, the lexer validates standard thousands grouping (`1-3` leading digits followed by `,ddd` groups) and classifies invalid patterns such as `1,23,45` or trailing `1,250,` as `MALFORMED_AMOUNT`.
3. Separate shorthand unit words (`2.5` followed by whitespace and `mio`) are resolved in `rfq_fsm` only at turn completion, preventing premature emission before the scale suffix arrives.

## 4. State and Version Propagation

Currency-pair specifications and desk notional limits are versioned in `desk_blotter`:

1. Publishing a pair spec update requires an `expected_revision` match (optimistic concurrency control). Upon commit, the repository increments `spec_version` and emits a `SpecVersionSnapshot`.
2. `rfq_fsm` stamps each assembled `DraftRfqIntent` with the desk's observed `spec_version`.
3. `notional_guard` validates every draft against the current active `SpecVersionSnapshot`. If a desk limit was tightened or a currency pair was halted, stale drafts or halted-pair quotes are routed to `ambiguous_quotes` with `STALE_SPEC_VERSION` or `PAIR_HALTED`, and `ambiguous_quotes` records the version invalidation event so downstream blotter writes cannot commit under superseded limits.

## 5. Persistence and Failure Isolation

`desk_blotter` runs SQLite in WAL mode (`PRAGMA journal_mode=WAL`, `PRAGMA busy_timeout=5000`) under a re-entrant lock per repository instance. RFQ commits derive a deterministic SHA-256 `idempotency_key` from `(desk_id, turn_seq, ref_id, action, pair, side, notional, tenor)` so replay of chunks or retries never duplicate blotter rows. Quarantined lines update the resync anchor to the next turn boundary so malformed chatter cannot corrupt valid RFQs that follow on the same desk.
