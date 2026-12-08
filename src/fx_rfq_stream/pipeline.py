from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import json
import os
from pathlib import Path
import threading

from fx_rfq_stream.ambiguous_quotes import (
    AmbiguousQuoteStore,
    QuarantineConfig,
    QuarantineRecord,
)
from fx_rfq_stream.chat_intake import (
    ChatIntakeService,
    IntakeConfig,
    IntakeResult,
    IntakeStatus,
)
from fx_rfq_stream.chunk_utf import IncrementalUtf8Decoder
from fx_rfq_stream.cut_tester import (
    AdversarialChatFuzzer,
    BenchmarkReport,
    CutEquivalenceReport,
    CutEquivalenceTester,
    FuzzReport,
    StreamBenchmarker,
)
from fx_rfq_stream.desk_blotter import (
    CommittedRfq,
    DeskBlotterRepository,
    DeskRecord,
    PairSpec,
    SpecVersionSnapshot,
)
from fx_rfq_stream.notional_guard import (
    DecisionStatus,
    GuardPolicyConfig,
    NotionalGuardService,
)
from fx_rfq_stream.quote_lexer import LexerConfig, StreamingQuoteLexer
from fx_rfq_stream.rfq_fsm import FsmConfig, RfqStateMachine


@dataclass(frozen=True)
class PipelineConfig:
    data_dir: Path
    intake: IntakeConfig = IntakeConfig()
    lexer: LexerConfig = LexerConfig()
    fsm: FsmConfig = FsmConfig()
    guard: GuardPolicyConfig = GuardPolicyConfig()
    quarantine: QuarantineConfig = QuarantineConfig()

    @classmethod
    def from_env(cls, data_dir: str | Path | None = None) -> "PipelineConfig":
        resolved_dir = Path(
            data_dir
            or os.environ.get("APP_DATA_DIR")
            or "/tmp/fx_rfq_stream_data"
        )
        return cls(data_dir=resolved_dir)


@dataclass
class DeskSessionState:
    desk_id: str
    decoder: IncrementalUtf8Decoder
    lexer: StreamingQuoteLexer
    fsm: RfqStateMachine


class FxRfqPipeline:
    """Coordinator wiring all eight streaming FX RFQ domain modules."""

    def __init__(self, config: PipelineConfig | None = None) -> None:
        self._config = config or PipelineConfig.from_env()
        self._config.data_dir.mkdir(parents=True, exist_ok=True)
        self._blotter = DeskBlotterRepository(self._config.data_dir / "fx_rfq_blotter.db")
        self._intake = ChatIntakeService(self._config.intake)
        self._guard = NotionalGuardService(self._config.guard)
        self._quarantine = AmbiguousQuoteStore(self._config.quarantine)
        self._sessions: dict[str, DeskSessionState] = {}
        self._lock = threading.RLock()

    @property
    def blotter(self) -> DeskBlotterRepository:
        return self._blotter

    @property
    def intake(self) -> ChatIntakeService:
        return self._intake

    @property
    def quarantine_store(self) -> AmbiguousQuoteStore:
        return self._quarantine

    def close(self) -> None:
        self._blotter.close()

    def active_spec_snapshot(self) -> SpecVersionSnapshot:
        return self._blotter.get_active_spec_snapshot()

    def register_desk(self, desk_id: str, desk_name: str = "") -> DeskRecord:
        with self._lock:
            record = self._blotter.create_or_get_desk(desk_id, desk_name)
            self._intake.register_desk(record.desk_id)
            if record.desk_id not in self._sessions:
                self._sessions[record.desk_id] = DeskSessionState(
                    desk_id=record.desk_id,
                    decoder=IncrementalUtf8Decoder(),
                    lexer=StreamingQuoteLexer(self._config.lexer),
                    fsm=RfqStateMachine(
                        desk_id=record.desk_id,
                        spec_version=record.active_spec_version,
                        config=self._config.fsm,
                    ),
                )
            return record

    def _get_session(self, desk_id: str) -> DeskSessionState:
        session = self._sessions.get(desk_id)
        if session is None:
            record = self._blotter.get_desk(desk_id)
            if record is None:
                raise KeyError(f"desk '{desk_id}' is not registered")
            self._intake.register_desk(record.desk_id)
            session = DeskSessionState(
                desk_id=record.desk_id,
                decoder=IncrementalUtf8Decoder(),
                lexer=StreamingQuoteLexer(self._config.lexer),
                fsm=RfqStateMachine(
                    desk_id=record.desk_id,
                    spec_version=record.active_spec_version,
                    config=self._config.fsm,
                ),
            )
            self._sessions[record.desk_id] = session
        return session

    def _apply_drafts(
        self,
        session: DeskSessionState,
        drafts: list,
    ) -> tuple[list[CommittedRfq], list[QuarantineRecord]]:
        snapshot = self._blotter.get_active_spec_snapshot()
        min_ver = self._quarantine.min_version_for_desk(session.desk_id)
        committed: list[CommittedRfq] = []
        quarantined: list[QuarantineRecord] = []

        for draft in drafts:
            decision = self._guard.evaluate(draft, snapshot, min_allowed_version=min_ver)
            if decision.status == DecisionStatus.ACCEPTED and decision.rfq is not None:
                rfq = decision.rfq
                row, _ = self._blotter.commit_rfq(
                    idempotency_key=rfq.idempotency_key,
                    desk_id=rfq.desk_id,
                    turn_seq=rfq.turn_seq,
                    ref_id=rfq.ref_id,
                    action=rfq.action,
                    side=rfq.side,
                    pair=rfq.pair,
                    base_ccy=rfq.base_ccy,
                    quote_ccy=rfq.quote_ccy,
                    notional=rfq.notional,
                    tenor=rfq.tenor,
                    spec_version=rfq.spec_version,
                    byte_start=rfq.byte_start,
                    byte_end=rfq.byte_end,
                    remarks=rfq.remarks,
                )
                self._quarantine.note_valid_turn_resync(session.desk_id, rfq.byte_end)
                committed.append(row)
            elif decision.quarantine is not None:
                cand = decision.quarantine
                qrec = self._quarantine.quarantine(
                    desk_id=cand.desk_id,
                    turn_seq=cand.turn_seq,
                    error_code=cand.error_code,
                    reason=cand.reason,
                    raw_excerpt=cand.raw_excerpt,
                    byte_offset=cand.byte_offset,
                    spec_version=cand.spec_version,
                    resync_anchor=cand.resync_anchor,
                )
                self._blotter.append_quarantine_audit(qrec.to_audit_entry())
                quarantined.append(qrec)

        dec_snap = session.decoder.snapshot()
        self._blotter.save_checkpoint(
            desk_id=session.desk_id,
            byte_offset=dec_snap.byte_offset,
            char_offset=dec_snap.char_offset,
            turn_seq=session.fsm.turn_seq,
            spec_version=session.fsm.active_spec_version,
        )
        return committed, quarantined

    def ingest_chunk(
        self,
        desk_id: str,
        payload: bytes,
        seq_no: int | None = None,
        eof: bool = False,
    ) -> dict[str, object]:
        with self._lock:
            session = self._get_session(desk_id)
            intake_res: IntakeResult = self._intake.ingest_chunk(
                desk_id=desk_id,
                payload=payload,
                seq_no=seq_no,
                eof=eof,
            )
            if intake_res.status != IntakeStatus.ACCEPTED:
                return {
                    "desk_id": desk_id,
                    "intake_status": intake_res.status.value,
                    "reason": intake_res.reason,
                    "seq_no": intake_res.seq_no,
                    "buffered_bytes": intake_res.buffered_bytes,
                    "committed_rfqs": [],
                    "quarantined": [],
                }

            drained = self._intake.drain_desk(desk_id)
            all_committed: list[CommittedRfq] = []
            all_quarantined: list[QuarantineRecord] = []

            for env in drained:
                decoded = session.decoder.feed(env.payload, final=env.eof)
                tokens = session.lexer.feed_chars(decoded.chars)
                if env.eof:
                    tokens.extend(session.lexer.flush_eof())
                drafts = session.fsm.feed_tokens(tokens)
                if env.eof:
                    drafts.extend(session.fsm.flush_eof())
                c_rows, q_rows = self._apply_drafts(session, drafts)
                all_committed.extend(c_rows)
                all_quarantined.extend(q_rows)

            return {
                "desk_id": desk_id,
                "intake_status": intake_res.status.value,
                "seq_no": intake_res.seq_no,
                "accepted_bytes": intake_res.accepted_bytes,
                "committed_rfqs": [r.to_dict() for r in all_committed],
                "quarantined": [q.to_dict() for q in all_quarantined],
            }

    def flush_desk(self, desk_id: str) -> dict[str, object]:
        with self._lock:
            session = self._get_session(desk_id)
            decoded = session.decoder.feed(b"", final=True)
            tokens = session.lexer.feed_chars(decoded.chars) + session.lexer.flush_eof()
            drafts = session.fsm.feed_tokens(tokens) + session.fsm.flush_eof()
            committed, quarantined = self._apply_drafts(session, drafts)
            return {
                "desk_id": desk_id,
                "flushed": True,
                "committed_rfqs": [r.to_dict() for r in committed],
                "quarantined": [q.to_dict() for q in quarantined],
            }

    def publish_pair_specs(
        self,
        updates: list[PairSpec],
        expected_revision: int,
        sync_desks: bool = True,
    ) -> dict[str, object]:
        """Propagates a new pair-spec / limit version across desk_blotter, rfq_fsm, notional_guard, and ambiguous_quotes."""
        with self._lock:
            prev_snap = self._blotter.get_active_spec_snapshot()
            new_snap = self._blotter.publish_pair_spec_update(
                updates=updates,
                expected_revision=expected_revision,
                sync_desks=sync_desks,
            )
            invalidated_desks: list[str] = []
            for desk_id, session in self._sessions.items():
                self._quarantine.propagate_spec_version(
                    desk_id=desk_id,
                    previous_version=prev_snap.version,
                    snapshot=new_snap,
                )
                invalidated_desks.append(desk_id)
                if sync_desks:
                    session.fsm.update_spec_version(new_snap)
            return {
                "previous_version": prev_snap.version,
                "active_spec": new_snap.to_dict(),
                "synced_desks": invalidated_desks if sync_desks else [],
                "fenced_desks": invalidated_desks,
            }

    def sync_desk_to_active_spec(self, desk_id: str) -> DeskRecord:
        with self._lock:
            desk = self._blotter.get_desk(desk_id)
            if desk is None:
                raise KeyError(f"desk '{desk_id}' not found")
            snap = self._blotter.get_active_spec_snapshot()
            updated = self._blotter.update_desk_spec_version(
                desk_id=desk_id,
                target_version=snap.version,
                expected_revision=desk.revision,
            )
            session = self._get_session(desk_id)
            session.fsm.update_spec_version(snap)
            return updated

    def get_desk_rfqs(self, desk_id: str, limit: int = 200) -> dict[str, object]:
        desk = self._blotter.get_desk(desk_id)
        if desk is None:
            raise KeyError(f"desk '{desk_id}' not found")
        rfqs = self._blotter.list_rfqs(desk_id, limit=limit)
        ckpt = self._blotter.get_checkpoint(desk_id)
        q_stats = self._quarantine.get_stats(desk_id)
        return {
            "desk": desk.to_dict(),
            "checkpoint": ckpt.to_dict() if ckpt else None,
            "rfq_count": len(rfqs),
            "rfqs": [r.to_dict() for r in rfqs],
            "quarantine_summary": q_stats.to_dict(),
        }

    def get_desk_quarantine(self, desk_id: str, limit: int = 100) -> dict[str, object]:
        desk = self._blotter.get_desk(desk_id)
        if desk is None:
            raise KeyError(f"desk '{desk_id}' not found")
        mem_records = self._quarantine.list_records(desk_id, limit=limit)
        audit_records = self._blotter.list_quarantine_audit(desk_id, limit=limit)
        stats = self._quarantine.get_stats(desk_id)
        return {
            "desk_id": desk_id,
            "stats": stats.to_dict(),
            "records": [r.to_dict() for r in mem_records],
            "audit_count": len(audit_records),
        }

    def run_demo(self, fixture_path: Path | None = None) -> dict[str, object]:
        sample_lines: list[str]
        desk_id = "ldn-g10-spot"
        desk_name = "London G10 Spot & Forward Desk"
        if fixture_path is not None and fixture_path.is_file():
            loaded = json.loads(fixture_path.read_text(encoding="utf-8"))
            desk_id = str(loaded.get("desk_id", desk_id))
            desk_name = str(loaded.get("desk_name", desk_name))
            sample_lines = [str(line) for line in loaded.get("chat_lines", [])]
        else:
            sample_lines = [
                "[LDN-01] BUY EUR/USD 1,250,000.50 @ SPOT [ref=RFQ-1001] 客户欧元即期买盘",
                "[LDN-02] SELL USD/CNH 5M @ 1M [ref=RFQ-1002] 美元离岸人民币远期",
                "[LDN-01] BID GBP/JPY £2.5 mio @ 3M [ref=RFQ-1003] 英镑日元三个月询价",
                "[LDN-04] BID/OFFER EUR/USD 5M @ SPOT [ref=RFQ-BAD-1] two-way market check",
                "[LDN-04] BUY EUR/USD 1,23,45 @ SPOT [ref=RFQ-BAD-2] malformed comma",
                "[LDN-05] SELL USD/EUR 1,000,000 @ SPOT [ref=RFQ-BAD-3] inverted pair",
                "[LDN-01] BUY AUD/USD 750k @ 1W [ref=RFQ-1005] Sydney close",
            ]

        self.register_desk(desk_id, desk_name)
        raw_stream = ("\ufeff" + "\r\n".join(sample_lines) + "\r\n").encode("utf-8")

        # Feed in small 5-byte chunks to split commas, decimals, pairs, and CJK symbols
        step = 5
        for idx in range(0, len(raw_stream), step):
            self.ingest_chunk(desk_id, raw_stream[idx : idx + step])
        self.flush_desk(desk_id)

        # Demonstrate versioned limit tightening propagation across modules
        snap = self.active_spec_snapshot()
        eur_spec = snap.get_pair("EUR/USD")
        assert eur_spec is not None
        tightened = PairSpec(
            pair="EUR/USD",
            base_ccy="EUR",
            quote_ccy="USD",
            min_notional=eur_spec.min_notional,
            max_notional=Decimal("1000000"),
            allowed_tenors=eur_spec.allowed_tenors,
            halted=False,
        )
        prop_result = self.publish_pair_specs([tightened], expected_revision=snap.revision, sync_desks=True)
        post_tighten = self.ingest_chunk(
            desk_id,
            "[LDN-09] BUY EUR/USD 2,500,000 @ SPOT [ref=RFQ-OVER-LIMIT]\n".encode("utf-8"),
        )

        tester = CutEquivalenceTester()
        eq_report: CutEquivalenceReport = tester.verify(raw_stream, snapshot=snap)
        rfq_summary = self.get_desk_rfqs(desk_id)

        return {
            "desk_id": desk_id,
            "journal_mode": self._blotter.journal_mode(),
            "accepted_rfqs": rfq_summary["rfq_count"],
            "quarantined_turns": rfq_summary["quarantine_summary"]["total_quarantined"],
            "resync_recoveries": rfq_summary["quarantine_summary"]["resync_recoveries"],
            "cut_equivalence": eq_report.to_dict(),
            "version_propagation": {
                "previous_version": prop_result["previous_version"],
                "new_version": prop_result["active_spec"]["version"],
                "post_tighten_quarantined": len(post_tighten["quarantined"]),
            },
            "sample_rfqs": rfq_summary["rfqs"][:5],
        }

    def run_benchmark(self, items: int = 1500, chunk_size: int = 128) -> BenchmarkReport:
        bench = StreamBenchmarker()
        return bench.run(num_turns=items, chunk_size=chunk_size, snapshot=self.active_spec_snapshot())

    def run_fuzz(self, seed: int = 2026, iterations: int = 60) -> FuzzReport:
        fuzzer = AdversarialChatFuzzer()
        return fuzzer.run(seed=seed, iterations=iterations, snapshot=self.active_spec_snapshot())
