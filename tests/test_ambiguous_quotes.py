from __future__ import annotations

from decimal import Decimal
import unittest

from fx_rfq_stream.ambiguous_quotes import (
    AmbiguousQuoteStore,
    QuarantineConfig,
    QuarantineErrorCode,
)
from fx_rfq_stream.desk_blotter import PairSpec, SpecVersionSnapshot


class TestAmbiguousQuotes(unittest.TestCase):
    def test_quarantine_isolation_and_resync_recovery_counter(self) -> None:
        store = AmbiguousQuoteStore()
        rec = store.quarantine(
            desk_id="ldn-1",
            turn_seq=1,
            error_code=QuarantineErrorCode.AMBIGUOUS_TWO_WAY,
            reason="two-way quote",
            raw_excerpt="BID/OFFER EUR/USD 5M",
            byte_offset=0,
            spec_version=1,
            resync_anchor=24,
        )
        self.assertTrue(rec.record_id.startswith("QRN-"))
        self.assertTrue(store.note_valid_turn_resync("ldn-1", byte_offset=64))
        # Second valid turn in a row does not double-count recovery
        self.assertFalse(store.note_valid_turn_resync("ldn-1", byte_offset=96))

        stats = store.get_stats("ldn-1")
        self.assertEqual(stats.total_quarantined, 1)
        self.assertEqual(stats.resync_recoveries, 1)
        self.assertEqual(stats.last_resync_anchor, 64)
        self.assertEqual(stats.counts_by_code["AMBIGUOUS_TWO_WAY"], 1)

    def test_bounded_ring_eviction_prevents_unbounded_memory_growth(self) -> None:
        store = AmbiguousQuoteStore(QuarantineConfig(max_records_per_desk=5))
        for i in range(12):
            store.quarantine(
                desk_id="ldn-ring",
                turn_seq=i + 1,
                error_code=QuarantineErrorCode.MALFORMED_THOUSANDS_GROUPING,
                reason="bad comma",
                raw_excerpt=f"1,23,{i}",
                byte_offset=i * 10,
                spec_version=1,
                resync_anchor=(i + 1) * 10,
            )

        retained = store.list_records("ldn-ring", limit=20)
        stats = store.get_stats("ldn-ring")
        self.assertEqual(len(retained), 5)
        self.assertEqual(retained[0].turn_seq, 8)
        self.assertEqual(stats.total_quarantined, 12)
        self.assertEqual(stats.evicted_records, 7)

    def test_filter_by_error_code_and_multi_desk_totals(self) -> None:
        store = AmbiguousQuoteStore()
        store.quarantine(
            desk_id="d1",
            turn_seq=1,
            error_code=QuarantineErrorCode.INVERTED_PAIR,
            reason="USD/EUR",
            raw_excerpt="SELL USD/EUR 1M",
            byte_offset=0,
            spec_version=1,
            resync_anchor=16,
        )
        store.quarantine(
            desk_id="d1",
            turn_seq=2,
            error_code=QuarantineErrorCode.NOTIONAL_LIMIT_EXCEEDED,
            reason="over limit",
            raw_excerpt="BUY EUR/USD 90M",
            byte_offset=16,
            spec_version=1,
            resync_anchor=32,
        )
        store.quarantine(
            desk_id="d2",
            turn_seq=1,
            error_code=QuarantineErrorCode.TRUNCATED_EOF_INTENT,
            reason="eof",
            raw_excerpt="BUY EUR/USD 1,",
            byte_offset=0,
            spec_version=1,
            resync_anchor=14,
        )

        only_inv = store.list_records("d1", error_code=QuarantineErrorCode.INVERTED_PAIR)
        self.assertEqual(len(only_inv), 1)
        self.assertEqual(only_inv[0].turn_seq, 1)
        self.assertEqual(store.total_quarantined_all_desks(), 3)

    def test_spec_version_propagation_sets_desk_fence_and_tracks_halted_pairs(self) -> None:
        store = AmbiguousQuoteStore()
        halted_spec = PairSpec(
            pair="EUR/USD",
            base_ccy="EUR",
            quote_ccy="USD",
            min_notional=Decimal("10000"),
            max_notional=Decimal("1000000"),
            allowed_tenors=("SPOT",),
            halted=True,
        )
        snap = SpecVersionSnapshot(
            version=3,
            revision=3,
            updated_at="2026-12-08T00:00:00Z",
            specs={"EUR/USD": halted_spec},
        )
        ev = store.propagate_spec_version("ldn-1", previous_version=2, snapshot=snap)
        self.assertEqual(ev.active_version, 3)
        self.assertEqual(ev.halted_pairs, ("EUR/USD",))
        self.assertEqual(store.min_version_for_desk("ldn-1"), 3)
        self.assertEqual(len(store.list_invalidations("ldn-1")), 1)

    def test_excerpt_truncation_and_audit_entry_conversion(self) -> None:
        store = AmbiguousQuoteStore(QuarantineConfig(max_excerpt_chars=24))
        rec = store.quarantine(
            desk_id="d-trim",
            turn_seq=4,
            error_code=QuarantineErrorCode.TURN_LIMIT_EXCEEDED,
            reason="oversized turn",
            raw_excerpt="A" * 100,
            byte_offset=50,
            spec_version=2,
            resync_anchor=150,
        )
        self.assertEqual(len(rec.raw_excerpt), 24)
        audit = rec.to_audit_entry()
        self.assertEqual(audit.record_id, rec.record_id)
        self.assertEqual(audit.error_code, "TURN_LIMIT_EXCEEDED")

    def test_deterministic_record_id_across_replays(self) -> None:
        s1 = AmbiguousQuoteStore()
        s2 = AmbiguousQuoteStore()
        r1 = s1.quarantine(
            desk_id="desk-x",
            turn_seq=7,
            error_code=QuarantineErrorCode.MALFORMED_THOUSANDS_GROUPING,
            reason="bad",
            raw_excerpt="1,23,45",
            byte_offset=42,
            spec_version=1,
            resync_anchor=55,
        )
        r2 = s2.quarantine(
            desk_id="desk-x",
            turn_seq=7,
            error_code=QuarantineErrorCode.MALFORMED_THOUSANDS_GROUPING,
            reason="bad",
            raw_excerpt="1,23,45",
            byte_offset=42,
            spec_version=1,
            resync_anchor=55,
        )
        self.assertEqual(r1.record_id, r2.record_id)


if __name__ == "__main__":
    unittest.main()
