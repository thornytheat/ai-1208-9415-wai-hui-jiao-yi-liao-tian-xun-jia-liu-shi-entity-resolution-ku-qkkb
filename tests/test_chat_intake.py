from __future__ import annotations

import unittest

from fx_rfq_stream.chat_intake import (
    ChatIntakeService,
    IntakeConfig,
    IntakeError,
    IntakeStatus,
)


class TestChatIntake(unittest.TestCase):
    def test_bounded_buffer_backpressure_and_drain_recovery(self) -> None:
        svc = ChatIntakeService(IntakeConfig(max_buffer_bytes=128, max_chunk_bytes=64, high_watermark_ratio=0.75))
        svc.register_desk("ldn-fx")

        r1 = svc.ingest_chunk("ldn-fx", b"a" * 60, seq_no=1)
        r2 = svc.ingest_chunk("ldn-fx", b"b" * 60, seq_no=2)
        r3 = svc.ingest_chunk("ldn-fx", b"c" * 20, seq_no=3)

        self.assertEqual(r1.status, IntakeStatus.ACCEPTED)
        self.assertEqual(r2.status, IntakeStatus.ACCEPTED)
        self.assertTrue(r2.high_watermark_active)
        self.assertEqual(r3.status, IntakeStatus.BACKPRESSURE)

        drained = svc.drain_desk("ldn-fx", max_bytes=64)
        self.assertEqual(len(drained), 1)
        self.assertEqual(drained[0].seq_no, 1)

        r4 = svc.ingest_chunk("ldn-fx", b"c" * 20, seq_no=3)
        self.assertEqual(r4.status, IntakeStatus.ACCEPTED)
        metrics = svc.get_desk("ldn-fx").metrics()
        self.assertEqual(metrics.backpressure_events, 1)
        self.assertEqual(metrics.total_bytes_drained, 60)

    def test_duplicate_and_out_of_order_sequences_rejected(self) -> None:
        svc = ChatIntakeService(IntakeConfig(max_buffer_bytes=256, max_chunk_bytes=64))
        svc.register_desk("nyc-fx")

        self.assertEqual(svc.ingest_chunk("nyc-fx", b"hello", seq_no=5).status, IntakeStatus.ACCEPTED)
        dup = svc.ingest_chunk("nyc-fx", b"hello", seq_no=5)
        ooo = svc.ingest_chunk("nyc-fx", b"older", seq_no=3)
        neg = svc.ingest_chunk("nyc-fx", b"neg", seq_no=-1)

        self.assertEqual(dup.status, IntakeStatus.DUPLICATE)
        self.assertEqual(ooo.status, IntakeStatus.OUT_OF_ORDER)
        self.assertEqual(neg.status, IntakeStatus.OUT_OF_ORDER)

        m = svc.get_desk("nyc-fx").metrics()
        self.assertEqual(m.duplicate_chunks, 1)
        self.assertEqual(m.out_of_order_rejects, 2)

    def test_oversized_chunk_rejected_without_corrupting_sequence(self) -> None:
        svc = ChatIntakeService(IntakeConfig(max_buffer_bytes=256, max_chunk_bytes=32))
        svc.register_desk("tok-fx")

        bad = svc.ingest_chunk("tok-fx", b"x" * 33, seq_no=1)
        self.assertEqual(bad.status, IntakeStatus.CHUNK_TOO_LARGE)

        ok = svc.ingest_chunk("tok-fx", b"x" * 16, seq_no=1)
        self.assertEqual(ok.status, IntakeStatus.ACCEPTED)
        self.assertEqual(svc.get_desk("tok-fx").metrics().oversized_rejects, 1)

    def test_closed_desk_blocks_further_chunks(self) -> None:
        svc = ChatIntakeService()
        svc.register_desk("sin-fx")
        svc.close_desk("sin-fx")

        res = svc.ingest_chunk("sin-fx", b"BUY EUR/USD 1M\n", seq_no=1)
        self.assertEqual(res.status, IntakeStatus.DESK_CLOSED)
        self.assertTrue(svc.get_desk("sin-fx").metrics().closed)

    def test_multi_desk_isolation_and_aggregate_counters(self) -> None:
        svc = ChatIntakeService(IntakeConfig(max_buffer_bytes=128, max_chunk_bytes=64, max_desks=2))
        svc.register_desk("desk-a")
        svc.register_desk("desk-b")

        with self.assertRaises(IntakeError):
            svc.register_desk("desk-c")

        svc.ingest_chunk("desk-a", b"a" * 64)
        svc.ingest_chunk("desk-a", b"b" * 64)
        svc.ingest_chunk("desk-a", b"c" * 10)
        svc.ingest_chunk("desk-b", b"ok")

        agg = svc.aggregate_backpressure()
        self.assertEqual(agg["active_desks"], 2)
        self.assertEqual(agg["total_backpressure_events"], 1)
        self.assertEqual(agg["total_buffered_bytes"], 130)

    def test_invalid_config_and_unregistered_desk_errors(self) -> None:
        with self.assertRaises(IntakeError):
            ChatIntakeService(IntakeConfig(max_buffer_bytes=16))
        with self.assertRaises(IntakeError):
            ChatIntakeService(IntakeConfig(max_buffer_bytes=256, max_chunk_bytes=512))

        svc = ChatIntakeService()
        with self.assertRaises(IntakeError):
            svc.ingest_chunk("missing-desk", b"hi")


if __name__ == "__main__":
    unittest.main()
