from __future__ import annotations

from decimal import Decimal
import unittest

from fx_rfq_stream.ambiguous_quotes import QuarantineErrorCode
from fx_rfq_stream.chunk_utf import IncrementalUtf8Decoder
from fx_rfq_stream.desk_blotter import DEFAULT_PAIR_SPECS, PairSpec, SpecVersionSnapshot
from fx_rfq_stream.notional_guard import (
    DecisionStatus,
    NotionalGuardService,
    parse_decimal_notional,
)
from fx_rfq_stream.quote_lexer import StreamingQuoteLexer
from fx_rfq_stream.rfq_fsm import RfqStateMachine


def _make_snapshot(version: int = 1, overrides: dict[str, PairSpec] | None = None) -> SpecVersionSnapshot:
    specs = {s.pair: s for s in DEFAULT_PAIR_SPECS}
    if overrides:
        specs.update(overrides)
    return SpecVersionSnapshot(version=version, revision=version, updated_at="2026-12-08T00:00:00Z", specs=specs)


def _eval_line(
    line: bytes,
    snapshot: SpecVersionSnapshot,
    draft_version: int | None = None,
    min_ver: int = 1,
):
    dec = IncrementalUtf8Decoder()
    lex = StreamingQuoteLexer()
    fsm = RfqStateMachine(desk_id="ldn-guard", spec_version=draft_version or snapshot.version)
    out = dec.feed(line, final=True)
    drafts = fsm.feed_tokens(lex.feed_chars(out.chars) + lex.flush_eof()) + fsm.flush_eof()
    guard = NotionalGuardService()
    return [guard.evaluate(d, snapshot, min_allowed_version=min_ver) for d in drafts]


class TestNotionalGuard(unittest.TestCase):
    def test_exact_decimal_notional_normalization_without_float_drift(self) -> None:
        self.assertEqual(parse_decimal_notional("1250000.50"), Decimal("1250000.50"))
        self.assertEqual(parse_decimal_notional("2.5M"), Decimal("2500000.00"))
        self.assertEqual(parse_decimal_notional("750K"), Decimal("750000.00"))
        self.assertEqual(parse_decimal_notional("0.15M"), Decimal("150000.00"))
        self.assertEqual(parse_decimal_notional("0.30000001M"), Decimal("300000.01"))

        snap = _make_snapshot()
        decisions = _eval_line(b"BUY EUR/USD \xe2\x82\xac1,250,000.50 @ SPOT [ref=D1]\n", snap)
        self.assertEqual(len(decisions), 1)
        self.assertEqual(decisions[0].status, DecisionStatus.ACCEPTED)
        assert decisions[0].rfq is not None
        self.assertEqual(decisions[0].rfq.notional, Decimal("1250000.50"))
        self.assertEqual(decisions[0].rfq.base_ccy, "EUR")

    def test_blocks_two_way_quotes_and_conflicting_sides(self) -> None:
        snap = _make_snapshot()
        d1 = _eval_line(b"BID/OFFER EUR/USD 5M @ SPOT\n", snap)[0]
        d2 = _eval_line(b"BUY SELL EUR/USD 5M @ SPOT\n", snap)[0]

        self.assertEqual(d1.status, DecisionStatus.QUARANTINED)
        assert d1.quarantine is not None
        self.assertEqual(d1.quarantine.error_code, QuarantineErrorCode.AMBIGUOUS_TWO_WAY)

        self.assertEqual(d2.status, DecisionStatus.QUARANTINED)
        assert d2.quarantine is not None
        self.assertEqual(d2.quarantine.error_code, QuarantineErrorCode.AMBIGUOUS_TWO_WAY)

    def test_blocks_inverted_pair_unknown_pair_and_currency_prefix_mismatch(self) -> None:
        snap = _make_snapshot()
        inv = _eval_line(b"SELL USD/EUR 1,000,000 @ SPOT\n", snap)[0]
        unk = _eval_line(b"BUY XXX/YYY 1,000,000 @ SPOT\n", snap)[0]
        mis = _eval_line("BUY EUR/USD £1,000,000 @ SPOT\n".encode("utf-8"), snap)[0]

        self.assertEqual(inv.quarantine.error_code, QuarantineErrorCode.INVERTED_PAIR)
        self.assertEqual(unk.quarantine.error_code, QuarantineErrorCode.UNKNOWN_PAIR)
        self.assertEqual(mis.quarantine.error_code, QuarantineErrorCode.CURRENCY_PREFIX_MISMATCH)

    def test_enforces_desk_notional_ceiling_and_minimum_lot(self) -> None:
        snap = _make_snapshot()
        over = _eval_line(b"BUY EUR/USD 55,000,000 @ SPOT\n", snap)[0]
        under = _eval_line(b"BUY EUR/USD 5,000 @ SPOT\n", snap)[0]

        self.assertEqual(over.quarantine.error_code, QuarantineErrorCode.NOTIONAL_LIMIT_EXCEEDED)
        self.assertEqual(under.quarantine.error_code, QuarantineErrorCode.NOTIONAL_BELOW_MIN)

    def test_rejects_stale_spec_version_and_halted_pair(self) -> None:
        halted_eur = PairSpec(
            pair="EUR/USD",
            base_ccy="EUR",
            quote_ccy="USD",
            min_notional=Decimal("10000"),
            max_notional=Decimal("50000000"),
            allowed_tenors=("SPOT", "1M"),
            halted=True,
        )
        snap_v2 = _make_snapshot(version=2, overrides={"EUR/USD": halted_eur})

        stale = _eval_line(b"BUY USD/CNH 1M @ SPOT\n", snap_v2, draft_version=1)[0]
        halted = _eval_line(b"BUY EUR/USD 1M @ SPOT\n", snap_v2, draft_version=2)[0]

        self.assertEqual(stale.quarantine.error_code, QuarantineErrorCode.STALE_SPEC_VERSION)
        self.assertEqual(halted.quarantine.error_code, QuarantineErrorCode.PAIR_HALTED)

    def test_rejects_truncated_eof_malformed_grouping_and_bad_tenor(self) -> None:
        snap = _make_snapshot()
        eof_d = _eval_line(b"BUY EUR/USD 1,250,000 @ SPOT", snap)[0]
        bad_g = _eval_line(b"BUY EUR/USD 1,23,45 @ SPOT\n", snap)[0]
        bad_t = _eval_line(b"BUY EUR/USD 1,250,000 @ 99Z\n", snap)[0]

        self.assertEqual(eof_d.quarantine.error_code, QuarantineErrorCode.TRUNCATED_EOF_INTENT)
        self.assertEqual(bad_g.quarantine.error_code, QuarantineErrorCode.MALFORMED_THOUSANDS_GROUPING)
        self.assertEqual(bad_t.quarantine.error_code, QuarantineErrorCode.UNSUPPORTED_TENOR)


if __name__ == "__main__":
    unittest.main()
