from __future__ import annotations

import unittest

from fx_rfq_stream.chunk_utf import IncrementalUtf8Decoder
from fx_rfq_stream.quote_lexer import LexerConfig, StreamingQuoteLexer, TokenKind


def _lex_chunks(chunks: list[bytes], config: LexerConfig | None = None) -> list:
    dec = IncrementalUtf8Decoder()
    lex = StreamingQuoteLexer(config)
    tokens = []
    for chunk in chunks:
        out = dec.feed(chunk, final=False)
        tokens.extend(lex.feed_chars(out.chars))
    tail = dec.feed(b"", final=True)
    tokens.extend(lex.feed_chars(tail.chars))
    tokens.extend(lex.flush_eof())
    return tokens


class TestQuoteLexer(unittest.TestCase):
    def test_cross_chunk_thousands_comma_and_decimal_split_never_corrupts_amount(self) -> None:
        line = b"BUY EUR/USD 1,250,000.50 @ SPOT [ref=TRD-1]\n"
        whole = _lex_chunks([line])
        # Adversarially split immediately before and after every comma and decimal point
        adversarial = [
            b"BUY EUR/",
            b"USD 1",
            b",",
            b"250",
            b",",
            b"000",
            b".",
            b"50 @",
            b" SP",
            b"OT [ref=TRD-1]\n",
        ]
        split_tokens = _lex_chunks(adversarial)
        one_byte = _lex_chunks([line[i : i + 1] for i in range(len(line))])

        self.assertEqual(split_tokens, whole)
        self.assertEqual(one_byte, whole)
        amt = [t for t in split_tokens if t.kind == TokenKind.AMOUNT]
        self.assertEqual(len(amt), 1)
        self.assertEqual(amt[0].raw, "1,250,000.50")
        self.assertEqual(amt[0].normalized, "1250000.50")

    def test_shorthand_amounts_and_at_tenor_disambiguation_for_1m_and_3m(self) -> None:
        line = b"BUY EUR/USD 1M @ 3M; SELL USD/CNH 2.5 mio @ 1M\n"
        one_byte = _lex_chunks([line[i : i + 1] for i in range(len(line))])

        amounts = [t for t in one_byte if t.kind == TokenKind.AMOUNT]
        tenors = [t for t in one_byte if t.kind == TokenKind.TENOR]
        scales = [t for t in one_byte if t.kind == TokenKind.SCALE_UNIT]

        self.assertEqual([a.normalized for a in amounts], ["1M", "2.5"])
        self.assertEqual([s.normalized for s in scales], ["M"])
        self.assertEqual([t.normalized for t in tenors], ["3M", "1M"])

    def test_malformed_comma_groupings_and_leading_trailing_commas_flagged(self) -> None:
        samples = [
            b"BUY EUR/USD 1,23,45 @ SPOT\n",
            b"BUY EUR/USD 1,250, @ SPOT\n",
            b"BUY EUR/USD ,500,000 @ SPOT\n",
            b"BUY EUR/USD 1.2.3 @ SPOT\n",
        ]
        for raw in samples:
            one_byte = _lex_chunks([raw[i : i + 1] for i in range(len(raw))])
            whole = _lex_chunks([raw])
            self.assertEqual(one_byte, whole)
            malformed = [t for t in one_byte if t.kind == TokenKind.MALFORMED_AMOUNT]
            self.assertEqual(len(malformed), 1, f"expected MALFORMED_AMOUNT for {raw!r}")

    def test_cjk_sides_and_currency_symbols_without_spaces_tokenized_invariantly(self) -> None:
        raw = "买入€2,500,000.00 EUR/USD @ SPOT 紧急\n".encode("utf-8")
        whole = _lex_chunks([raw])
        one_byte = _lex_chunks([raw[i : i + 1] for i in range(len(raw))])
        self.assertEqual(one_byte, whole)

        kinds = [(t.kind, t.normalized) for t in one_byte]
        self.assertIn((TokenKind.SIDE, "BUY"), kinds)
        self.assertIn((TokenKind.CURRENCY_SYMBOL, "EUR"), kinds)
        self.assertIn((TokenKind.AMOUNT, "2500000.00"), kinds)
        self.assertIn((TokenKind.PAIR, "EUR/USD"), kinds)
        self.assertIn((TokenKind.REMARK, "紧急"), kinds)

    def test_two_way_quote_tokens_and_slashless_iso_pairs(self) -> None:
        raw = b"BID/OFFER EURUSD 5M @ SPOT; 2WAY GBP/JPY 1M\n"
        tokens = _lex_chunks([raw[i : i + 1] for i in range(len(raw))])
        two_ways = [t for t in tokens if t.kind == TokenKind.SIDE_TWO_WAY]
        pairs = [t for t in tokens if t.kind == TokenKind.PAIR]

        self.assertEqual([t.normalized for t in two_ways], ["BID/OFFER", "2WAY"])
        self.assertEqual([p.normalized for p in pairs], ["EUR/USD", "GBP/JPY"])

    def test_nested_bracket_overflow_and_unclosed_bracket_detected(self) -> None:
        raw = b"[[[[[ref=OVERFLOW]]]]] BUY EUR/USD 1M\n[unclosed BUY EUR/USD 1M\n"
        tokens = _lex_chunks([raw], config=LexerConfig(max_bracket_depth=3))
        errors = [t for t in tokens if t.kind == TokenKind.BRACKET_ERROR]
        self.assertEqual(len(errors), 2)
        self.assertIn("depth", errors[0].error_detail)
        self.assertIn("unclosed", errors[1].error_detail)


if __name__ == "__main__":
    unittest.main()
