from __future__ import annotations

import unittest

from fx_rfq_stream.cut_tester import (
    AdversarialChatFuzzer,
    CutEquivalenceTester,
    StreamBenchmarker,
    build_comma_decimal_cuts,
    build_random_cuts,
)


class TestCutTester(unittest.TestCase):
    def test_comma_decimal_and_one_byte_cuts_match_whole_stream_exactly(self) -> None:
        stream = (
            "\ufeff"
            "[LDN-01] BUY EUR/USD €1,250,000.50 @ SPOT [ref=E-1] 欧元买盘\r\n"
            "[LDN-02] SELL USD/CNH 2.5 mio @ 1M [ref=E-2] 美元离岸\n"
            "[LDN-03] BID GBP/JPY £750,000.25 @ 3M [ref=E-3] cross\n"
            "[LDN-04] BID/OFFER EUR/USD 5M @ SPOT [ref=BAD-1] two-way\n"
            "[LDN-05] BUY EUR/USD 1,23,45 @ SPOT [ref=BAD-2] malformed comma\n"
            "[LDN-06] SELL USD/EUR 1,000,000 @ SPOT [ref=BAD-3] inverted\n"
            "[LDN-07] BUY AUD/USD 750k @ 1W [ref=E-4] resync ok\n"
        ).encode("utf-8")

        tester = CutEquivalenceTester()
        report = tester.verify(stream, random_seeds=(11, 22, 33, 44))
        self.assertTrue(report.all_equivalent, f"mismatches: {report.mismatches}")
        self.assertEqual(report.baseline_accepted, 4)
        self.assertEqual(report.baseline_quarantined, 3)
        self.assertEqual(len(report.profiles), 7)

    def test_comma_decimal_cut_builder_actually_splits_every_separator(self) -> None:
        raw = "BUY EUR/USD €1,250,000.50 @ SPOT\n".encode("utf-8")
        chunks = build_comma_decimal_cuts(raw)
        self.assertEqual(b"".join(chunks), raw)
        self.assertIn(b",", chunks)
        self.assertIn(b".", chunks)
        self.assertIn(b"/", chunks)
        self.assertIn(b"@", chunks)

    def test_random_cut_builder_is_deterministic_and_lossless(self) -> None:
        raw = b"BUY EUR/USD 1,250,000.50 @ SPOT\nSELL USD/JPY 5M @ 1M\n"
        c1 = build_random_cuts(raw, seed=123, max_step=5)
        c2 = build_random_cuts(raw, seed=123, max_step=5)
        self.assertEqual(c1, c2)
        self.assertEqual(b"".join(c1), raw)

    def test_truncated_eof_payload_matches_across_all_cut_profiles(self) -> None:
        raw = (
            b"BUY EUR/USD 1,250,000.50 @ SPOT [ref=OK-1]\n"
            b"BUY EUR/USD 1,250,"
        )
        report = CutEquivalenceTester().verify(raw, random_seeds=(7, 13))
        self.assertTrue(report.all_equivalent)
        self.assertEqual(report.baseline_accepted, 1)
        self.assertEqual(report.baseline_quarantined, 1)

    def test_stream_benchmarker_reports_throughput_p95_and_peak_memory(self) -> None:
        bench = StreamBenchmarker()
        rep = bench.run(num_turns=400, chunk_size=96)
        self.assertEqual(rep.turns, 400)
        self.assertEqual(rep.accepted_rfqs + rep.quarantined_turns, 400)
        self.assertGreater(rep.turns_per_sec, 0.0)
        self.assertGreaterEqual(rep.p95_chunk_ms, rep.p50_chunk_ms)
        self.assertGreater(rep.peak_memory_bytes, 0)

    def test_adversarial_chat_fuzzer_zero_failures_and_multiple_error_codes(self) -> None:
        fuzzer = AdversarialChatFuzzer()
        rep = fuzzer.run(seed=777, iterations=25)
        self.assertEqual(rep.equivalence_failures, 0)
        self.assertEqual(rep.unhandled_errors, ())
        self.assertEqual(rep.equivalence_passes, 25)
        self.assertGreater(rep.accepted_total, 25)
        self.assertGreater(rep.quarantined_total, 25)
        self.assertGreaterEqual(len(rep.quarantine_by_code), 4)


if __name__ == "__main__":
    unittest.main()
