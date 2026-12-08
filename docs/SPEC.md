# Specification: fx-rfq-stream

## 1. Input Stream Format

Trader chat messages are UTF-8 encoded text streams organized into turns separated by `\n`, `\r\n`, or `;`.

Canonical RFQ turn grammar:

```text
[TRADER_HANDLE] [ACTION] <SIDE> <CCY1/CCY2> [CCY_SYMBOL]<AMOUNT>[SCALE] [@ <TENOR>] [[ref=<ID>]] [free-text remarks]
```

Supported elements:

- `TRADER_HANDLE`: optional prefix such as `[LDN-01]` or `trader_a:`.
- `ACTION`: `NEW` (default), `AMEND`, `CANCEL`.
- `SIDE`: `BUY`, `BID`, `买`, `买入` -> normalized `BUY`; `SELL`, `OFFER`, `卖`, `卖出` -> normalized `SELL`. Two-way expressions (`BID/OFFER`, `2WAY`, `TWO-WAY`, or conflicting `BUY` + `SELL` in the same turn) are classified as ambiguous and quarantined.
- `PAIR`: ISO 4217 base/quote pair with slash (`EUR/USD`, `USD/CNH`, `GBP/JPY`, `USD/JPY`, `AUD/USD`, `EUR/GBP`) or 6-letter canonical pair (`EURUSD`). Inverted market pairs (e.g. `USD/EUR`) and unregistered pairs are quarantined.
- `AMOUNT`:
  - Plain decimal: `1250000`, `1250000.50`
  - US/interbank comma-grouped decimal: `1,250,000`, `1,250,000.50` (every comma group after the first must contain exactly 3 digits)
  - Shorthand scale: `k` (`10^3`), `m` / `mio` (`10^6`), `b` / `bn` / `bio` (`10^9`), attached (`5M`, `2.5mio`) or space-separated (`2.5 mio`, `5 M`)
  - Optional leading currency symbol (`€`, `$`, `£`, `¥`), validated to match the pair's base currency.
- `TENOR`: optional `@ SPOT`, `@ 1M`, `@ 3M`, `@ 1W`, `@ 2W`, `@ 6M`, `@ 1Y`, `@ ON`, `@ TN`, `@ SN`, `@ TOM` (defaults to `SPOT` when omitted on `NEW`/`AMEND` if allowed by pair spec).
- `ref`: optional `[ref=RFQ-1001]` or `ref=RFQ-1001` identifier.

## 2. Error and Quarantine Codes

| Code | Meaning |
| --- | --- |
| `MALFORMED_THOUSANDS_GROUPING` | Invalid comma grouping (e.g. `1,23,45`), trailing comma (`1,250,`), or multiple decimal points |
| `AMBIGUOUS_TWO_WAY` | Two-way quote (`BID/OFFER`, `2WAY`) or conflicting trade directions in one turn |
| `INVERTED_PAIR` | Known currency pair expressed in inverted market convention (e.g. `USD/EUR`) |
| `UNKNOWN_PAIR` | Unregistered currency pair not present in active desk specification |
| `CURRENCY_PREFIX_MISMATCH` | Leading currency symbol does not match the pair's base currency |
| `UNSUPPORTED_TENOR` | Tenor not permitted by active pair specification |
| `NOTIONAL_LIMIT_EXCEEDED` | Normalized Decimal notional exceeds pair ceiling |
| `NOTIONAL_BELOW_MIN` | Normalized Decimal notional is below pair minimum lot |
| `TRUNCATED_EOF_INTENT` | Stream reached EOF mid-turn without a closing turn delimiter or complete entity |
| `INCOMPLETE_INTENT` | Turn ended without required side, pair, or notional fields |
| `TURN_LIMIT_EXCEEDED` | Single turn exceeded configured character, token, or bracket nesting limit |
| `STALE_SPEC_VERSION` | Draft intent was parsed under a superseded pair-spec version |
| `PAIR_HALTED` | Trading on the target currency pair is halted in the active specification |
| `UTF8_DECODE_ERROR` | Invalid byte sequence encountered during incremental UTF-8 decoding |

## 3. Persistence Schema (`desk_blotter`)

SQLite WAL database located under `APP_DATA_DIR` (or explicit constructor path):

- `pair_spec_versions`: `(version, pair, base_ccy, quote_ccy, min_notional, max_notional, allowed_tenors_json, halted, revision, updated_at)`
- `desks`: `(desk_id, desk_name, active_spec_version, status, revision, created_at)`
- `rfq_blotter`: `(idempotency_key PRIMARY KEY, rfq_id, desk_id, turn_seq, ref_id, action, side, pair, notional_decimal, tenor, spec_version, byte_start, byte_end, remarks, created_at)`
- `desk_checkpoints`: `(desk_id PRIMARY KEY, byte_offset, char_offset, turn_seq, spec_version, updated_at)`
- `quarantine_log`: `(record_id PRIMARY KEY, desk_id, turn_seq, error_code, reason, raw_excerpt, byte_offset, spec_version, resync_anchor, created_at)`

## 4. Operational Targets

- Exact `Decimal` arithmetic for all notional computations; zero floating-point conversion for monetary values.
- Identical accepted RFQ outputs and quarantine error sets across whole-stream, 1-byte, comma/decimal boundary, and randomized chunk cuts.
- Bounded per-desk intake buffer, bounded per-turn parser state, and bounded in-memory quarantine ring.
