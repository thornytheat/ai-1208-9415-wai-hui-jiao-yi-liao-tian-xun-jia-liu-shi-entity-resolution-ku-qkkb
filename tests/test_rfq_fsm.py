from __future__ import annotations

import unittest

from fx_rfq_stream.chunk_utf import IncrementalUtf8Decoder
from fx_rfq_stream.desk_blotter.contracts import SpecVersionSnapshot
from fx_rfq_stream.quote_lexer import StreamingQuoteLexer
from fx_rfq_stream.rfq_fsm import FsmConfig, RfqAction, RfqStateMachine


def _parse_drafts(
    raw: bytes,
    fsm: RfqStateMachine | None = None,
    step: int = 1,
) -> list:
    dec = IncrementalUtf8Decoder()
    lex = StreamingQuoteLexer()
    machine = fsm or RfqStateMachine(desk_id="ldn-test", spec_version=1)
    drafts = []
    for idx in range(0, len(raw), step):
        out = dec.feed(raw[idx : idx + step], final=False)
        drafts.extend(machine.feed_tokens(lex.feed_chars(out.chars)))
    tail = dec.feed(b"", final=True)
    drafts.extend(machine.feed_tokens(lex.feed_chars(tail.chars) + lex.flush_eof()))
    drafts.extend(machine.flush_eof())
    return drafts


class TestRfqFsm(unittest.TestCase):
    def test_assembles_multi_token_new_amend_cancel_turns_with_deferred_mio_unit(self) -> None:
        raw = (
            b"[LDN-01] BUY EUR/USD 2.5 mio @ 3M [ref=R-1] client hedge\n"
            b"[LDN-01] AMEND BUY EUR/USD 3,500,000.50 @ 3M [ref=R-1] upsize\n"
            b"[LDN-01] CANCEL EUR/USD [ref=R-1] pulled\n"
        )
        drafts = _parse_drafts(raw, step=2)
        self.assertEqual(len(drafts), 3)

        self.assertEqual(drafts[0].action, RfqAction.NEW)
        self.assertEqual(drafts[0].amount_normalized, "2.5M")
        self.assertEqual(drafts[0].tenor, "3M")
        self.assertEqual(drafts[0].ref_id, "R-1")

        self.assertEqual(drafts[1].action, RfqAction.AMEND)
        self.assertEqual(drafts[1].amount_normalized, "3500000.50")

        self.assertEqual(drafts[2].action, RfqAction.CANCEL)
        self.assertEqual(drafts[2].ref_id, "R-1")

    def test_eof_without_delimiter_marked_truncated_not_early_emitted(self) -> None:
        raw = b"BUY EUR/USD 1,250,000 @ SPOT\nBUY USD/CNH 1,250,"
        dec = IncrementalUtf8Decoder()
        lex = StreamingQuoteLexer()
        fsm = RfqStateMachine(desk_id="ldn-test", spec_version=1)

        out = dec.feed(raw, final=False)
        first_batch = fsm.feed_tokens(lex.feed_chars(out.chars))
        # Only the newline-terminated turn may emit before EOF
        self.assertEqual(len(first_batch), 1)
        self.assertFalse(first_batch[0].eof_truncated)

        tail = dec.feed(b"", final=True)
        eof_batch = fsm.feed_tokens(lex.feed_chars(tail.chars) + lex.flush_eof()) + fsm.flush_eof()
        self.assertEqual(len(eof_batch), 1)
        self.assertTrue(eof_batch[0].eof_truncated)
        self.assertEqual(eof_batch[0].malformed_amount_raw, "1,250,")

    def test_turn_token_and_char_bounds_enforced_with_next_line_resync(self) -> None:
        long_line = ("BUY EUR/USD 1M " + "junk " * 40 + "\n").encode("utf-8")
        next_line = b"SELL USD/CNH 5M @ 1M [ref=OK-2]\n"
        fsm = RfqStateMachine(
            desk_id="ldn-test",
            spec_version=1,
            config=FsmConfig(max_tokens_per_turn=12, max_pending_chars=128),
        )
        drafts = _parse_drafts(long_line + next_line, fsm=fsm, step=7)
        self.assertEqual(len(drafts), 2)
        self.assertTrue(drafts[0].turn_limit_exceeded)
        self.assertFalse(drafts[1].turn_limit_exceeded)
        self.assertEqual(drafts[1].pair, "USD/CNH")
        self.assertEqual(drafts[1].ref_id, "OK-2")

    def test_spec_version_stamping_preserves_in_flight_turn_version(self) -> None:
        dec = IncrementalUtf8Decoder()
        lex = StreamingQuoteLexer()
        fsm = RfqStateMachine(desk_id="ldn-test", spec_version=1)

        # Start a turn under spec v1
        t1 = lex.feed_chars(dec.feed(b"BUY EUR/USD 1,250,", final=False).chars)
        self.assertEqual(fsm.feed_tokens(t1), [])

        # Update spec to v2 mid-turn
        fsm.update_spec_version(SpecVersionSnapshot(version=2, revision=2, updated_at="now", specs={}))

        # Finish turn 1 and feed turn 2
        t2 = lex.feed_chars(dec.feed(b"000 @ SPOT\nSELL EUR/USD 1M @ SPOT\n", final=True).chars) + lex.flush_eof()
        drafts = fsm.feed_tokens(t2) + fsm.flush_eof()
        self.assertEqual(len(drafts), 2)
        self.assertEqual(drafts[0].spec_version, 1)
        self.assertEqual(drafts[1].spec_version, 2)

    def test_conflicting_sides_and_unsupported_tenor_captured_on_draft(self) -> None:
        raw = b"BUY SELL EUR/USD 5M @ 99Z\n"
        drafts = _parse_drafts(raw, step=3)
        self.assertEqual(len(drafts), 1)
        self.assertEqual(drafts[0].sides_seen, ("BUY", "SELL"))
        self.assertEqual(drafts[0].unsupported_tenor_raw, "99Z")

    def test_metrics_track_amend_cancel_and_oversized_counts(self) -> None:
        raw = (
            b"BUY EUR/USD 1M @ SPOT\n"
            b"AMEND BUY EUR/USD 2M @ SPOT [ref=A1]\n"
            b"CANCEL EUR/USD [ref=A1]\n"
        )
        fsm = RfqStateMachine(desk_id="ldn-metrics", spec_version=1)
        _parse_drafts(raw, fsm=fsm, step=5)
        m = fsm.metrics()
        self.assertEqual(m.completed_turns, 3)
        self.assertEqual(m.amend_turns, 1)
        self.assertEqual(m.cancel_turns, 1)
        self.assertEqual(m.pending_tokens, 0)


if __name__ == "__main__":
    unittest.main()
