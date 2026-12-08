from __future__ import annotations

import unittest

from fx_rfq_stream.chunk_utf import IncrementalUtf8Decoder


class TestChunkUtf(unittest.TestCase):
    def test_one_byte_split_multibyte_currency_and_cjk_exact_offsets(self) -> None:
        text = "买入 €1,250,000 £2M ¥50M 💱\n"
        raw = text.encode("utf-8")

        whole = IncrementalUtf8Decoder()
        w_out = whole.feed(raw, final=True)

        bytewise = IncrementalUtf8Decoder()
        b_chars = []
        b_text = []
        for idx in range(len(raw)):
            out = bytewise.feed(raw[idx : idx + 1], final=False)
            b_chars.extend(out.chars)
            b_text.append(out.text)
        tail = bytewise.feed(b"", final=True)
        b_chars.extend(tail.chars)
        b_text.append(tail.text)

        self.assertEqual("".join(b_text), text)
        self.assertEqual(w_out.text, text)
        self.assertEqual(b_chars, w_out.chars)
        self.assertEqual(bytewise.snapshot().byte_offset, len(raw))
        self.assertEqual(bytewise.snapshot().char_offset, len(text))

    def test_leading_bom_split_across_one_byte_chunks_stripped_once(self) -> None:
        raw = b"\xef\xbb\xbfBUY \xef\xbb\xbfEUR/USD\n"
        dec = IncrementalUtf8Decoder(strip_leading_bom=True)
        collected = []
        bom_hits = 0
        for b in raw:
            out = dec.feed(bytes([b]), final=False)
            collected.append(out.text)
            if out.bom_stripped_now:
                bom_hits += 1
        collected.append(dec.feed(b"", final=True).text)

        result = "".join(collected)
        self.assertEqual(bom_hits, 1)
        self.assertTrue(result.startswith("BUY "))
        # Mid-stream U+FEFF must NOT be silently stripped
        self.assertIn("\ufeffEUR/USD", result)
        self.assertEqual(dec.snapshot().byte_offset, len(raw))

    def test_split_crlf_across_chunk_boundary_emits_single_newline(self) -> None:
        dec = IncrementalUtf8Decoder(normalize_crlf=True)
        o1 = dec.feed(b"LINE1\r", final=False)
        o2 = dec.feed(b"\nLINE2\r\n", final=False)
        o3 = dec.feed(b"", final=True)

        full_text = o1.text + o2.text + o3.text
        self.assertEqual(full_text, "LINE1\nLINE2\n")
        self.assertEqual(dec.snapshot().line_no, 3)
        self.assertEqual(dec.snapshot().col_no, 0)
        # First newline spans both \r and \n bytes (5..7)
        nl_char = o2.chars[0]
        self.assertEqual(nl_char.char, "\n")
        self.assertEqual((nl_char.byte_start, nl_char.byte_end), (5, 7))

    def test_invalid_utf8_lead_and_overlong_bytes_emit_structured_errors(self) -> None:
        # 0xFF invalid lead, 0xC0 0xAF overlong slash, followed by valid ASCII
        raw = b"AB\xff\xc0\xafCD"
        dec = IncrementalUtf8Decoder()
        out = dec.feed(raw, final=True)

        self.assertEqual(out.text, "AB\ufffd\ufffd\ufffdCD")
        self.assertEqual(len(out.errors), 3)
        self.assertEqual(dec.snapshot().byte_offset, len(raw))
        self.assertEqual(dec.snapshot().error_count, 3)

    def test_truncated_multibyte_sequence_at_eof_reported(self) -> None:
        # € is E2 82 AC; feed only first two bytes then final=True
        dec = IncrementalUtf8Decoder()
        o1 = dec.feed(b"EUR \xe2\x82", final=False)
        self.assertEqual(o1.text, "EUR ")
        self.assertEqual(dec.snapshot().pending_bytes, 2)

        o2 = dec.feed(b"", final=True)
        self.assertEqual(o2.text, "\ufffd")
        self.assertEqual(len(o2.errors), 1)
        self.assertIn("truncated", o2.errors[0].reason)
        self.assertEqual(dec.snapshot().byte_offset, 6)

    def test_reset_restores_clean_offsets_and_bom_detection(self) -> None:
        dec = IncrementalUtf8Decoder()
        dec.feed(b"\xef\xbb\xbfEUR/USD\n", final=True)
        self.assertTrue(dec.snapshot().bom_stripped)
        self.assertGreater(dec.snapshot().byte_offset, 0)

        dec.reset()
        snap = dec.snapshot()
        self.assertEqual(snap.byte_offset, 0)
        self.assertEqual(snap.char_offset, 0)
        self.assertEqual(snap.line_no, 1)
        self.assertFalse(snap.bom_stripped)


if __name__ == "__main__":
    unittest.main()
