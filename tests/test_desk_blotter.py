from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import tempfile
import threading
import unittest

from fx_rfq_stream.desk_blotter import (
    BlotterError,
    DeskBlotterRepository,
    OptimisticLockError,
    PairSpec,
    QuarantineAuditEntry,
)


class TestDeskBlotter(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test_blotter_")
        self.db_path = Path(self._tmp.name) / "blotter.db"
        self.repo = DeskBlotterRepository(self.db_path)

    def tearDown(self) -> None:
        self.repo.close()
        self._tmp.cleanup()

    def test_sqlite_wal_enabled_and_default_pair_specs_seeded(self) -> None:
        self.assertEqual(self.repo.journal_mode(), "wal")
        snap = self.repo.get_active_spec_snapshot()
        self.assertEqual(snap.version, 1)
        self.assertEqual(snap.revision, 1)
        self.assertIsNotNone(snap.get_pair("EUR/USD"))
        self.assertIsNotNone(snap.get_pair("USD/CNH"))
        self.assertEqual(snap.inverted_match("USD/EUR"), "EUR/USD")

    def test_optimistic_locking_rejects_stale_pair_spec_revision(self) -> None:
        snap1 = self.repo.get_active_spec_snapshot()
        upd = PairSpec(
            pair="EUR/USD",
            base_ccy="EUR",
            quote_ccy="USD",
            min_notional=Decimal("10000"),
            max_notional=Decimal("10000000"),
            allowed_tenors=("SPOT", "1M"),
            halted=False,
        )
        snap2 = self.repo.publish_pair_spec_update([upd], expected_revision=snap1.revision)
        self.assertEqual(snap2.version, 2)
        self.assertEqual(snap2.get_pair("EUR/USD").max_notional, Decimal("10000000"))

        # Second writer with stale expected_revision=1 must fail
        with self.assertRaises(OptimisticLockError) as ctx:
            self.repo.publish_pair_spec_update([upd], expected_revision=1)
        self.assertEqual(ctx.exception.actual_revision, 2)

    def test_idempotent_rfq_commit_prevents_duplicates_across_retries(self) -> None:
        self.repo.create_or_get_desk("ldn-1", "London Spot")
        row1, created1 = self.repo.commit_rfq(
            idempotency_key="idem-key-001",
            desk_id="ldn-1",
            turn_seq=1,
            ref_id="RFQ-1001",
            action="NEW",
            side="BUY",
            pair="EUR/USD",
            base_ccy="EUR",
            quote_ccy="USD",
            notional=Decimal("1250000.50"),
            tenor="SPOT",
            spec_version=1,
            byte_start=0,
            byte_end=48,
            remarks="client buy",
        )
        row2, created2 = self.repo.commit_rfq(
            idempotency_key="idem-key-001",
            desk_id="ldn-1",
            turn_seq=1,
            ref_id="RFQ-1001",
            action="NEW",
            side="BUY",
            pair="EUR/USD",
            base_ccy="EUR",
            quote_ccy="USD",
            notional=Decimal("1250000.50"),
            tenor="SPOT",
            spec_version=1,
            byte_start=0,
            byte_end=48,
            remarks="client buy",
        )
        self.assertTrue(created1)
        self.assertFalse(created2)
        self.assertEqual(row1.rfq_id, row2.rfq_id)
        self.assertEqual(len(self.repo.list_rfqs("ldn-1")), 1)

    def test_checkpoint_and_quarantine_audit_persist_across_reopen(self) -> None:
        self.repo.create_or_get_desk("nyc-1", "NY Desk")
        self.repo.save_checkpoint("nyc-1", byte_offset=512, char_offset=480, turn_seq=9, spec_version=1)
        self.repo.append_quarantine_audit(
            QuarantineAuditEntry(
                record_id="QRN-ABC123",
                desk_id="nyc-1",
                turn_seq=4,
                error_code="MALFORMED_THOUSANDS_GROUPING",
                reason="bad comma",
                raw_excerpt="1,23,45",
                byte_offset=120,
                spec_version=1,
                resync_anchor=150,
                created_at="2026-12-08T00:00:00Z",
            )
        )
        self.repo.close()

        reopened = DeskBlotterRepository(self.db_path)
        try:
            ckpt = reopened.get_checkpoint("nyc-1")
            assert ckpt is not None
            self.assertEqual(ckpt.byte_offset, 512)
            self.assertEqual(ckpt.turn_seq, 9)
            audits = reopened.list_quarantine_audit("nyc-1")
            self.assertEqual(len(audits), 1)
            self.assertEqual(audits[0].record_id, "QRN-ABC123")
        finally:
            reopened.close()
        # Re-open self.repo so tearDown close() is clean
        self.repo = DeskBlotterRepository(self.db_path)

    def test_concurrent_idempotent_commits_under_wal_lock(self) -> None:
        self.repo.create_or_get_desk("tok-1", "Tokyo")
        results: list[bool] = []
        lock = threading.Lock()

        def worker(i: int) -> None:
            _, created = self.repo.commit_rfq(
                idempotency_key=f"idem-{i % 4}",
                desk_id="tok-1",
                turn_seq=i % 4 + 1,
                ref_id=f"R-{i % 4}",
                action="NEW",
                side="SELL",
                pair="USD/JPY",
                base_ccy="USD",
                quote_ccy="JPY",
                notional=Decimal("2500000.00"),
                tenor="SPOT",
                spec_version=1,
                byte_start=0,
                byte_end=30,
                remarks="concurrent",
            )
            with lock:
                results.append(created)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(results.count(True), 4)
        self.assertEqual(len(self.repo.list_rfqs("tok-1")), 4)

    def test_invalid_pair_spec_bounds_and_desk_version_lock(self) -> None:
        bad = PairSpec(
            pair="EUR/USD",
            base_ccy="EUR",
            quote_ccy="USD",
            min_notional=Decimal("50000"),
            max_notional=Decimal("10000"),
            allowed_tenors=("SPOT",),
        )
        with self.assertRaises(BlotterError):
            self.repo.publish_pair_spec_update([bad], expected_revision=1)

        desk = self.repo.create_or_get_desk("sin-1")
        updated = self.repo.update_desk_spec_version("sin-1", target_version=2, expected_revision=desk.revision)
        self.assertEqual(updated.active_spec_version, 2)
        with self.assertRaises(OptimisticLockError):
            self.repo.update_desk_spec_version("sin-1", target_version=3, expected_revision=1)


if __name__ == "__main__":
    unittest.main()
