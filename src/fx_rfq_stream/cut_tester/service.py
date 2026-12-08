from __future__ import annotations

from datetime import datetime, timezone
import random
import time
import tracemalloc

from fx_rfq_stream.ambiguous_quotes.service import AmbiguousQuoteStore
from fx_rfq_stream.chunk_utf.service import IncrementalUtf8Decoder
from fx_rfq_stream.desk_blotter.contracts import SpecVersionSnapshot
from fx_rfq_stream.desk_blotter.service import DEFAULT_PAIR_SPECS
from fx_rfq_stream.notional_guard.contracts import DecisionStatus
from fx_rfq_stream.notional_guard.service import NotionalGuardService
from fx_rfq_stream.quote_lexer.service import StreamingQuoteLexer
from fx_rfq_stream.rfq_fsm.service import RfqStateMachine

from .contracts import (
    BenchmarkReport,
    CutEquivalenceReport,
    CutProfileResult,
    FuzzReport,
)


def default_spec_snapshot(version: int = 1) -> SpecVersionSnapshot:
    return SpecVersionSnapshot(
        version=version,
        revision=version,
        updated_at=datetime.now(timezone.utc).isoformat(),
        specs={spec.pair: spec for spec in DEFAULT_PAIR_SPECS},
    )


def build_comma_decimal_cuts(raw: bytes) -> list[bytes]:
    """Partitions raw bytes right before and after every ',', '.', '/', '@', and inside UTF-8 multibytes."""
    if not raw:
        return []
    cut_points: set[int] = {0, len(raw)}
    targets = {ord(","), ord("."), ord("/"), ord("@"), ord("\r"), ord("\n")}
    for i, b in enumerate(raw):
        if b in targets or b >= 0x80:
            cut_points.add(i)
            if i + 1 <= len(raw):
                cut_points.add(i + 1)
    ordered = sorted(cut_points)
    return [raw[a:b] for a, b in zip(ordered, ordered[1:]) if b > a]


def build_random_cuts(raw: bytes, seed: int, max_step: int = 9) -> list[bytes]:
    if not raw:
        return []
    rng = random.Random(seed)
    chunks: list[bytes] = []
    pos = 0
    total = len(raw)
    while pos < total:
        step = rng.randint(1, max_step)
        chunks.append(raw[pos : pos + step])
        pos += step
    return chunks


def _run_stream_once(
    chunks: list[bytes],
    snapshot: SpecVersionSnapshot,
    desk_id: str = "cut-verify",
) -> tuple[tuple[tuple[object, ...], ...], tuple[tuple[int, str], ...]]:
    decoder = IncrementalUtf8Decoder()
    lexer = StreamingQuoteLexer()
    fsm = RfqStateMachine(desk_id=desk_id, spec_version=snapshot.version)
    guard = NotionalGuardService()
    quarantine = AmbiguousQuoteStore()

    accepted: list[tuple[object, ...]] = []
    quarantined: list[tuple[int, str]] = []

    def process_drafts(drafts: list) -> None:
        for draft in drafts:
            decision = guard.evaluate(draft, snapshot)
            if decision.status == DecisionStatus.ACCEPTED and decision.rfq is not None:
                quarantine.note_valid_turn_resync(desk_id, draft.byte_end)
                accepted.append(decision.rfq.equivalence_tuple())
            elif decision.quarantine is not None:
                q = decision.quarantine
                quarantine.quarantine(
                    desk_id=q.desk_id,
                    turn_seq=q.turn_seq,
                    error_code=q.error_code,
                    reason=q.reason,
                    raw_excerpt=q.raw_excerpt,
                    byte_offset=q.byte_offset,
                    spec_version=q.spec_version,
                    resync_anchor=q.resync_anchor,
                )
                quarantined.append((q.turn_seq, q.error_code.value))

    for chunk in chunks:
        decoded = decoder.feed(chunk, final=False)
        tokens = lexer.feed_chars(decoded.chars)
        process_drafts(fsm.feed_tokens(tokens))

    final_decoded = decoder.feed(b"", final=True)
    final_tokens = lexer.feed_chars(final_decoded.chars) + lexer.flush_eof()
    process_drafts(fsm.feed_tokens(final_tokens))
    process_drafts(fsm.flush_eof())
    return tuple(accepted), tuple(quarantined)


class CutEquivalenceTester:
    """Verifies identical RFQ and quarantine results across arbitrary byte chunkings."""

    def verify(
        self,
        raw_bytes: bytes,
        snapshot: SpecVersionSnapshot | None = None,
        random_seeds: tuple[int, ...] = (17, 42, 99),
    ) -> CutEquivalenceReport:
        spec_snap = snapshot or default_spec_snapshot()
        baseline_acc, baseline_qrn = _run_stream_once([raw_bytes], spec_snap)

        plans: list[tuple[str, list[bytes]]] = [
            ("whole_stream", [raw_bytes]),
            ("one_byte_cuts", [raw_bytes[i : i + 1] for i in range(len(raw_bytes))]),
            ("comma_decimal_utf8_cuts", build_comma_decimal_cuts(raw_bytes)),
        ]
        for seed in random_seeds:
            plans.append((f"random_seed_{seed}", build_random_cuts(raw_bytes, seed=seed)))

        results: list[CutProfileResult] = []
        mismatches: list[str] = []

        for name, chunks in plans:
            acc, qrn = _run_stream_once(chunks, spec_snap)
            matches = (acc == baseline_acc) and (qrn == baseline_qrn)
            if not matches:
                mismatches.append(
                    f"profile '{name}' diverged: accepted={len(acc)} vs {len(baseline_acc)}, "
                    f"quarantined={len(qrn)} vs {len(baseline_qrn)}"
                )
            results.append(
                CutProfileResult(
                    profile_name=name,
                    chunk_count=len(chunks),
                    accepted_signatures=acc,
                    quarantine_signatures=qrn,
                    matches_baseline=matches,
                )
            )

        return CutEquivalenceReport(
            total_bytes=len(raw_bytes),
            baseline_accepted=len(baseline_acc),
            baseline_quarantined=len(baseline_qrn),
            all_equivalent=not mismatches,
            profiles=tuple(results),
            mismatches=tuple(mismatches),
        )


class StreamBenchmarker:
    """Measures throughput, P50/P95 chunk latency, and peak memory with tracemalloc."""

    def run(
        self,
        num_turns: int = 1500,
        chunk_size: int = 128,
        snapshot: SpecVersionSnapshot | None = None,
    ) -> BenchmarkReport:
        spec_snap = snapshot or default_spec_snapshot()
        templates = [
            "[LDN-01] BUY EUR/USD 1,250,000.50 @ SPOT [ref=B-{i}] 客户欧元买盘\n",
            "[NYC-02] SELL USD/CNH 5M @ 1M [ref=B-{i}] 美元离岸人民币远期\n",
            "[TOK-03] BID GBP/JPY £2.5 mio @ 3M [ref=B-{i}] cross hedge\n",
            "[SIN-04] OFFER USD/JPY $3,750,000 @ SPOT [ref=B-{i}] fix order\n",
            "[LDN-05] BID/OFFER EUR/USD 5M @ SPOT [ref=B-{i}] two-way chatter\n",
        ]
        lines = [templates[i % len(templates)].format(i=i) for i in range(num_turns)]
        payload = "".join(lines).encode("utf-8")
        chunks = [payload[i : i + chunk_size] for i in range(0, len(payload), chunk_size)]

        decoder = IncrementalUtf8Decoder()
        lexer = StreamingQuoteLexer()
        fsm = RfqStateMachine(desk_id="bench-desk", spec_version=spec_snap.version)
        guard = NotionalGuardService()

        accepted_count = 0
        quarantined_count = 0
        chunk_latencies_ms: list[float] = []

        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        else:
            tracemalloc.reset_peak()

        t_start = time.perf_counter()
        for chunk in chunks:
            c0 = time.perf_counter()
            decoded = decoder.feed(chunk, final=False)
            tokens = lexer.feed_chars(decoded.chars)
            for draft in fsm.feed_tokens(tokens):
                decision = guard.evaluate(draft, spec_snap)
                if decision.status == DecisionStatus.ACCEPTED:
                    accepted_count += 1
                else:
                    quarantined_count += 1
            chunk_latencies_ms.append((time.perf_counter() - c0) * 1000.0)

        final_decoded = decoder.feed(b"", final=True)
        final_tokens = lexer.feed_chars(final_decoded.chars) + lexer.flush_eof()
        for draft in fsm.feed_tokens(final_tokens) + fsm.flush_eof():
            decision = guard.evaluate(draft, spec_snap)
            if decision.status == DecisionStatus.ACCEPTED:
                accepted_count += 1
            else:
                quarantined_count += 1

        elapsed_sec = max(time.perf_counter() - t_start, 1e-9)
        _, peak_bytes = tracemalloc.get_traced_memory()
        if not was_tracing:
            tracemalloc.stop()

        sorted_lat = sorted(chunk_latencies_ms) if chunk_latencies_ms else [0.0]
        p50 = sorted_lat[len(sorted_lat) // 2]
        p95_idx = min(len(sorted_lat) - 1, int(len(sorted_lat) * 0.95))
        p95 = sorted_lat[p95_idx]

        return BenchmarkReport(
            turns=num_turns,
            total_bytes=len(payload),
            chunk_size=chunk_size,
            chunk_count=len(chunks),
            accepted_rfqs=accepted_count,
            quarantined_turns=quarantined_count,
            elapsed_ms=elapsed_sec * 1000.0,
            turns_per_sec=num_turns / elapsed_sec,
            bytes_per_sec=len(payload) / elapsed_sec,
            p50_chunk_ms=p50,
            p95_chunk_ms=p95,
            peak_memory_bytes=peak_bytes,
        )


class AdversarialChatFuzzer:
    """Randomized adversarial FX chat stream generator and cut-equivalence fuzzer."""

    def __init__(self) -> None:
        self._tester = CutEquivalenceTester()

    def _generate_case(self, rng: random.Random, idx: int) -> bytes:
        valid_lines = [
            f"[LDN-1] BUY EUR/USD €1,250,000.50 @ SPOT [ref=FZ-{idx}-1] 欧元买盘\r\n",
            f"[NYC-2] SELL USD/CNH 2.5 mio @ 1M [ref=FZ-{idx}-2] 美元离岸\n",
            f"[TOK-3] BID GBP/JPY £750,000.25 @ 3M [ref=FZ-{idx}-3] GBP cross\n",
            f"[SIN-4] 买入 USD/JPY $5M @ SPOT [ref=FZ-{idx}-4] 日元即期\r\n",
            f"[HKG-5] OFFER AUD/USD 500k @ 1W [ref=FZ-{idx}-5] Sydney\n",
            f"[LDN-1] AMEND BUY EUR/USD 2,500,000.75 @ SPOT [ref=FZ-{idx}-1] upsize\n",
        ]
        adversarial_lines = [
            f"[BAD-1] BUY EUR/USD 1,23,45 @ SPOT [ref=ERR-{idx}-1] malformed comma\n",
            f"[BAD-2] BUY EUR/USD 1,250, @ SPOT [ref=ERR-{idx}-2] trailing comma\n",
            f"[BAD-3] BID/OFFER EUR/USD 5M @ SPOT [ref=ERR-{idx}-3] two-way quote\n",
            f"[BAD-4] SELL USD/EUR 1,000,000 @ SPOT [ref=ERR-{idx}-4] inverted pair\n",
            f"[BAD-5] BUY EUR/USD £1,000,000 @ SPOT [ref=ERR-{idx}-5] wrong ccy symbol\n",
            f"[BAD-6] BUY EUR/USD 95,000,000 @ SPOT [ref=ERR-{idx}-6] over ceiling\n",
            f"[BAD-7] BUY XXX/YYY 500,000 @ SPOT [ref=ERR-{idx}-7] unknown pair\n",
            f"[BAD-8] BUY EUR/USD 1,250,000 @ 99Z [ref=ERR-{idx}-8] bad tenor\n",
        ]
        chosen = rng.sample(valid_lines, k=rng.randint(2, 4)) + rng.sample(
            adversarial_lines, k=rng.randint(2, 4)
        )
        rng.shuffle(chosen)
        prefix = b"\xef\xbb\xbf" if idx % 3 == 0 else b""
        body = "".join(chosen).encode("utf-8")
        if idx % 4 == 0:
            body += f"[EOF-CUT] BUY EUR/USD 1,250,".encode("utf-8")
        return prefix + body

    def run(
        self,
        seed: int = 2026,
        iterations: int = 60,
        snapshot: SpecVersionSnapshot | None = None,
    ) -> FuzzReport:
        spec_snap = snapshot or default_spec_snapshot()
        rng = random.Random(seed)
        total_bytes = 0
        eq_pass = 0
        eq_fail = 0
        accepted_total = 0
        quarantined_total = 0
        by_code: dict[str, int] = {}
        unhandled: list[str] = []

        for i in range(iterations):
            raw = self._generate_case(rng, i)
            total_bytes += len(raw)
            try:
                report = self._tester.verify(raw, snapshot=spec_snap, random_seeds=(seed + i, seed + i + 1000))
                if report.all_equivalent:
                    eq_pass += 1
                else:
                    eq_fail += 1
                accepted_total += report.baseline_accepted
                quarantined_total += report.baseline_quarantined
                for _, code in report.profiles[0].quarantine_signatures:
                    by_code[code] = by_code.get(code, 0) + 1
            except Exception as exc:
                eq_fail += 1
                unhandled.append(f"iter {i}: {type(exc).__name__}: {exc}")

        return FuzzReport(
            seed=seed,
            iterations=iterations,
            total_bytes_tested=total_bytes,
            equivalence_passes=eq_pass,
            equivalence_failures=eq_fail,
            accepted_total=accepted_total,
            quarantined_total=quarantined_total,
            quarantine_by_code=by_code,
            unhandled_errors=tuple(unhandled),
        )
