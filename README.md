> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# fx-rfq-stream

Interbank FX trader chat streaming RFQ entity parser with cross-chunk thousands-separator protection, incremental UTF-8 offset accounting, Decimal notional validation, and SQLite WAL desk blotter persistence.

## Problem Scope

Over-the-counter FX desks negotiate spot and forward requests for quote (RFQ) over free-text chat rooms where network framing can split UTF-8 bytes, currency prefixes (`€`, `£`, `¥`, `$`), slash-delimited pairs (`EUR/USD`), shorthand scale suffixes (`2.5 mio`, `5M`, `750k`), and comma-grouped notionals (`1,250,000.50`) at arbitrary byte boundaries. Splitting `1,250,000.50` across chunks as `1,` and `250,000.50` can corrupt trade size by six orders of magnitude if tokenized chunk-by-chunk.

`fx-rfq-stream` processes arbitrary byte fragments through an eight-module streaming pipeline so that 1-byte chunks, comma/decimal boundary splits, random chunk partitions, and whole-stream inputs produce identical normalized RFQ intents and identical quarantine decisions.

## Architecture

- `chat_intake`: Bounded per-desk byte intake queues, sequence deduplication, and backpressure accounting.
- `chunk_utf`: Incremental UTF-8 decoder handling leading BOM, split multi-byte CJK/currency symbols, split CRLF, and exact byte-to-character offset tracking.
- `quote_lexer`: Character-level lookahead streaming lexer recognizing sides, ISO currency pairs, comma-grouped and shorthand notionals, tenors, reference tags, and malformed numeric syntax across arbitrary cuts.
- `rfq_fsm`: Turn-boundary RFQ state machine assembling NEW/AMEND/CANCEL draft intents with bounded token, character, and nesting limits.
- `notional_guard`: Full-intent buffering policy enforcing exact `Decimal` notional scaling, pair canonicalization, unambiguous side checks, currency prefix matching, and versioned desk limits.
- `ambiguous_quotes`: Bounded quarantine and resync store isolating ambiguous two-way chatter, malformed comma groupings, inverted pairs, and truncated EOF intents without disrupting subsequent turns.
- `desk_blotter`: SQLite WAL repository storing versioned currency-pair specs with optimistic locking, idempotent RFQ commits, desk checkpoints, and quarantine audit logs.
- `cut_tester`: 1-byte, comma/decimal-boundary, and random-cut equivalence verifier, latency/memory benchmarker, and adversarial chat fuzzer.

## Quick Start

Python 3.11 standard library only. No package installation is required.

```bash
# Run unit and integration test suite
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# Run end-to-end streaming demo
PYTHONPATH=src python3 -m fx_rfq_stream.cli demo

# Run throughput, P95 latency, and tracemalloc benchmark
PYTHONPATH=src python3 -m fx_rfq_stream.cli bench --items 1500

# Run adversarial split-cut fuzz suite
PYTHONPATH=src python3 -m fx_rfq_stream.cli fuzz --iterations 120

# Start HTTP API server (port 8000 inside container, 18314 on host via Compose)
PYTHONPATH=src python3 -m fx_rfq_stream.cli serve --host 0.0.0.0 --port 8000
```

## HTTP API

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/healthz` | Health probe returning active pair-spec version and database status |
| `GET` | `/routes` | Route catalog |
| `POST` | `/api/v1/desks` | Register or resume a trading desk stream |
| `POST` | `/api/v1/desks/<id>/chunks` | Feed raw UTF-8 or base64 chat bytes into a desk stream |
| `POST` | `/api/v1/desks/<id>/flush` | Signal EOF on a desk stream to flush pending tokens and audit truncated intents |
| `GET` | `/api/v1/desks/<id>/rfqs` | Query committed normalized RFQs and checkpoint state for a desk |
| `GET` | `/api/v1/desks/<id>/quarantine` | Inspect quarantined quotes and resync statistics for a desk |
| `POST` | `/api/v1/pair-specs` | Publish a new currency-pair specification or notional-limit version with optimistic locking |

## Docker Deployment

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18314/healthz
```
