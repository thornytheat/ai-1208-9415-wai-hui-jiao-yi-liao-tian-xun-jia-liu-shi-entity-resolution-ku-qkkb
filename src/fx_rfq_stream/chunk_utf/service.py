from __future__ import annotations

from .contracts import (
    DecodedChar,
    DecodeErrorSpan,
    DecodeOutput,
    DecoderStateSnapshot,
    OffsetPoint,
)

UTF8_BOM = b"\xef\xbb\xbf"


def _expected_utf8_len(first_byte: int) -> int:
    if first_byte < 0x80:
        return 1
    if 0xC2 <= first_byte <= 0xDF:
        return 2
    if 0xE0 <= first_byte <= 0xEF:
        return 3
    if 0xF0 <= first_byte <= 0xF4:
        return 4
    return 0


def _is_valid_utf8_sequence(seq: bytes) -> bool:
    length = len(seq)
    if length == 1:
        return seq[0] < 0x80
    if length == 2:
        b0, b1 = seq
        return 0xC2 <= b0 <= 0xDF and 0x80 <= b1 <= 0xBF
    if length == 3:
        b0, b1, b2 = seq
        if not (0x80 <= b1 <= 0xBF and 0x80 <= b2 <= 0xBF):
            return False
        if b0 == 0xE0:
            return 0xA0 <= b1 <= 0xBF
        if b0 == 0xED:
            return 0x80 <= b1 <= 0x9F
        return 0xE1 <= b0 <= 0xEF
    if length == 4:
        b0, b1, b2, b3 = seq
        if not (0x80 <= b1 <= 0xBF and 0x80 <= b2 <= 0xBF and 0x80 <= b3 <= 0xBF):
            return False
        if b0 == 0xF0:
            return 0x90 <= b1 <= 0xBF
        if b0 == 0xF4:
            return 0x80 <= b1 <= 0x8F
        return 0xF1 <= b0 <= 0xF3
    return False


class IncrementalUtf8Decoder:
    """Byte-accurate incremental UTF-8 decoder with BOM stripping and CRLF folding.

    Tracks exact cumulative byte offsets and character offsets across arbitrary
    1-byte or randomized chunk boundaries, including split CJK characters,
    currency symbols (€, £, ¥), 4-byte emoji, UTF-8 BOM, and split CR+LF.
    """

    def __init__(self, strip_leading_bom: bool = True, normalize_crlf: bool = True) -> None:
        self._strip_leading_bom = strip_leading_bom
        self._normalize_crlf = normalize_crlf
        self._pending = bytearray()
        self._stream_byte_pos = 0
        self._char_offset = 0
        self._line_no = 1
        self._col_no = 0
        self._at_stream_start = True
        self._bom_stripped = False
        self._pending_cr: tuple[int, int] | None = None
        self._error_count = 0

    def snapshot(self) -> DecoderStateSnapshot:
        return DecoderStateSnapshot(
            byte_offset=self._stream_byte_pos,
            char_offset=self._char_offset,
            line_no=self._line_no,
            col_no=self._col_no,
            pending_bytes=len(self._pending),
            bom_stripped=self._bom_stripped,
            pending_cr=self._pending_cr is not None,
            error_count=self._error_count,
        )

    def reset(self) -> None:
        self._pending.clear()
        self._stream_byte_pos = 0
        self._char_offset = 0
        self._line_no = 1
        self._col_no = 0
        self._at_stream_start = True
        self._bom_stripped = False
        self._pending_cr = None
        self._error_count = 0

    def _emit_char(
        self,
        ch: str,
        byte_start: int,
        byte_end: int,
        out_chars: list[DecodedChar],
        out_text: list[str],
    ) -> None:
        item = DecodedChar(
            char=ch,
            byte_start=byte_start,
            byte_end=byte_end,
            char_index=self._char_offset,
            line_no=self._line_no,
            col_no=self._col_no,
        )
        out_chars.append(item)
        out_text.append(ch)
        self._char_offset += 1
        if ch == "\n":
            self._line_no += 1
            self._col_no = 0
        else:
            self._col_no += 1

    def _push_decoded_codepoint(
        self,
        ch: str,
        byte_start: int,
        byte_end: int,
        out_chars: list[DecodedChar],
        out_text: list[str],
    ) -> None:
        if not self._normalize_crlf:
            self._emit_char(ch, byte_start, byte_end, out_chars, out_text)
            return

        if self._pending_cr is not None:
            cr_start, cr_end = self._pending_cr
            self._pending_cr = None
            if ch == "\n":
                self._emit_char("\n", cr_start, byte_end, out_chars, out_text)
                return
            self._emit_char("\n", cr_start, cr_end, out_chars, out_text)

        if ch == "\r":
            self._pending_cr = (byte_start, byte_end)
            return

        self._emit_char(ch, byte_start, byte_end, out_chars, out_text)

    def feed(self, data: bytes, final: bool = False) -> DecodeOutput:
        if data:
            self._pending.extend(data)

        out_chars: list[DecodedChar] = []
        out_text: list[str] = []
        errors: list[DecodeErrorSpan] = []
        bom_stripped_now = False

        idx = 0
        buf = bytes(self._pending)
        buf_len = len(buf)

        if self._at_stream_start and self._strip_leading_bom:
            if buf_len < 3 and not final:
                if buf == UTF8_BOM[:buf_len]:
                    return DecodeOutput(
                        text="",
                        chars=[],
                        errors=[],
                        bom_stripped_now=False,
                        end_point=OffsetPoint(
                            self._stream_byte_pos,
                            self._char_offset,
                            self._line_no,
                            self._col_no,
                        ),
                    )
                self._at_stream_start = False
            elif buf_len >= 3 and buf[:3] == UTF8_BOM:
                idx = 3
                self._stream_byte_pos += 3
                self._at_stream_start = False
                self._bom_stripped = True
                bom_stripped_now = True
            elif buf_len > 0 or final:
                self._at_stream_start = False

        while idx < buf_len:
            b0 = buf[idx]
            expected = _expected_utf8_len(b0)
            if expected == 0:
                byte_start = self._stream_byte_pos
                byte_end = byte_start + 1
                self._stream_byte_pos = byte_end
                self._error_count += 1
                errors.append(
                    DecodeErrorSpan(
                        byte_start=byte_start,
                        byte_end=byte_end,
                        raw_hex=buf[idx : idx + 1].hex(),
                        reason="invalid UTF-8 lead byte",
                    )
                )
                self._push_decoded_codepoint("\ufffd", byte_start, byte_end, out_chars, out_text)
                idx += 1
                continue

            available = buf_len - idx
            if available < expected:
                if not final:
                    # Verify prefix continuation bytes are valid before waiting for more bytes
                    prefix_valid = True
                    for pos in range(1, available):
                        if not (0x80 <= buf[idx + pos] <= 0xBF):
                            prefix_valid = False
                            break
                    if prefix_valid:
                        break
                # Either final=True with truncated multibyte sequence or invalid continuation byte
                bad_len = 1
                if available > 1:
                    while bad_len < available and bad_len < expected and (0x80 <= buf[idx + bad_len] <= 0xBF):
                        bad_len += 1
                bad_bytes = buf[idx : idx + bad_len]
                byte_start = self._stream_byte_pos
                byte_end = byte_start + bad_len
                self._stream_byte_pos = byte_end
                self._error_count += 1
                reason = (
                    "truncated UTF-8 sequence at EOF"
                    if final
                    else "invalid UTF-8 continuation byte"
                )
                errors.append(
                    DecodeErrorSpan(
                        byte_start=byte_start,
                        byte_end=byte_end,
                        raw_hex=bad_bytes.hex(),
                        reason=reason,
                    )
                )
                self._push_decoded_codepoint("\ufffd", byte_start, byte_end, out_chars, out_text)
                idx += bad_len
                continue

            seq = buf[idx : idx + expected]
            if not _is_valid_utf8_sequence(seq):
                byte_start = self._stream_byte_pos
                byte_end = byte_start + 1
                self._stream_byte_pos = byte_end
                self._error_count += 1
                errors.append(
                    DecodeErrorSpan(
                        byte_start=byte_start,
                        byte_end=byte_end,
                        raw_hex=buf[idx : idx + 1].hex(),
                        reason="overlong, surrogate, or out-of-range UTF-8 byte sequence",
                    )
                )
                self._push_decoded_codepoint("\ufffd", byte_start, byte_end, out_chars, out_text)
                idx += 1
                continue

            ch = seq.decode("utf-8")
            byte_start = self._stream_byte_pos
            byte_end = byte_start + expected
            self._stream_byte_pos = byte_end
            self._push_decoded_codepoint(ch, byte_start, byte_end, out_chars, out_text)
            idx += expected

        self._pending = bytearray(buf[idx:])

        if final and self._pending_cr is not None:
            cr_start, cr_end = self._pending_cr
            self._pending_cr = None
            self._emit_char("\n", cr_start, cr_end, out_chars, out_text)

        return DecodeOutput(
            text="".join(out_text),
            chars=out_chars,
            errors=errors,
            bom_stripped_now=bom_stripped_now,
            end_point=OffsetPoint(
                byte_offset=self._stream_byte_pos,
                char_offset=self._char_offset,
                line_no=self._line_no,
                col_no=self._col_no,
            ),
        )
