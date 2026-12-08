from __future__ import annotations

import re

from fx_rfq_stream.chunk_utf.contracts import DecodedChar

from .contracts import LexerConfig, LexerState, LexToken, TokenKind

CURRENCY_SYMBOLS: dict[str, str] = {
    "$": "USD",
    "€": "EUR",
    "£": "GBP",
    "¥": "JPY",
}

BUY_WORDS = {"BUY", "BID", "买", "买入"}
SELL_WORDS = {"SELL", "OFFER", "卖", "卖出"}
TWO_WAY_WORDS = {"BID/OFFER", "OFFER/BID", "BUY/SELL", "SELL/BUY", "2WAY", "TWO-WAY", "TWOWAY"}
ACTION_WORDS = {"NEW", "AMEND", "CANCEL", "CXL", "MOD", "MODIFY"}
TENOR_WORDS = {"ON", "TN", "SN", "TOM", "SPOT", "SP", "1W", "2W", "3W", "1M", "2M", "3M", "6M", "9M", "1Y", "2Y"}
SCALE_UNITS = {"K": "K", "M": "M", "MIO": "M", "MM": "M", "B": "B", "BN": "B", "BIO": "B"}

KNOWN_ISO_CURRENCIES = {
    "USD", "EUR", "GBP", "JPY", "CHF", "AUD", "NZD", "CAD",
    "CNH", "CNY", "HKD", "SGD", "SEK", "NOK", "MXN", "ZAR",
}

PAIR_SLASH_RE = re.compile(r"^[A-Za-z]{3}/[A-Za-z]{3}$")
PLAIN_NUM_RE = re.compile(r"^\d+(?:\.\d+)?$")
COMMA_NUM_RE = re.compile(r"^\d{1,3}(?:,\d{3})+(?:\.\d+)?$")
NUM_WITH_SUFFIX_RE = re.compile(r"^([0-9,\.]+)([A-Za-z]*)$")


def _is_cjk(ch: str) -> bool:
    code = ord(ch)
    return 0x4E00 <= code <= 0x9FFF or 0x3400 <= code <= 0x4DBF


def _is_ascii_word_start(ch: str) -> bool:
    return ("A" <= ch <= "Z") or ("a" <= ch <= "z") or ch == "_"


def _is_ascii_word_cont(ch: str) -> bool:
    return (
        ("A" <= ch <= "Z")
        or ("a" <= ch <= "z")
        or ("0" <= ch <= "9")
        or ch in {"_", "/", "-", "=", ":"}
    )


class StreamingQuoteLexer:
    """Character-by-character incremental lexer for FX trader chat RFQ streams.

    Never emits a numeric, currency-pair, or bracket token until a definitive
    boundary character arrives or flush_eof() is called, guaranteeing exact
    token equivalence across 1-byte, comma-split, and arbitrary random cuts.
    """

    def __init__(self, config: LexerConfig | None = None) -> None:
        self._config = config or LexerConfig()
        self._state = LexerState.IDLE
        self._buf: list[DecodedChar] = []
        self._bracket_depth = 0
        self._bracket_overflow = False
        self._expect_tenor = False
        self._num_has_letters = False

    def reset(self) -> None:
        self._state = LexerState.IDLE
        self._buf.clear()
        self._bracket_depth = 0
        self._bracket_overflow = False
        self._expect_tenor = False
        self._num_has_letters = False

    def has_pending(self) -> bool:
        return bool(self._buf)

    def _span(self, chars: list[DecodedChar]) -> tuple[int, int, int, int, int]:
        first = chars[0]
        last = chars[-1]
        return first.byte_start, last.byte_end, first.char_index, last.char_index + 1, first.line_no

    def _make_single_token(
        self,
        kind: TokenKind,
        dc: DecodedChar,
        normalized: str,
        error_detail: str = "",
    ) -> LexToken:
        return LexToken(
            kind=kind,
            raw=dc.char,
            normalized=normalized,
            byte_start=dc.byte_start,
            byte_end=dc.byte_end,
            char_start=dc.char_index,
            char_end=dc.char_index + 1,
            line_no=dc.line_no,
            error_detail=error_detail,
        )

    def _classify_word(self, raw: str, chars: list[DecodedChar]) -> LexToken:
        b_start, b_end, c_start, c_end, line_no = self._span(chars)
        upper = raw.upper()

        if raw.endswith(":") and len(raw) > 1:
            return LexToken(TokenKind.TRADER_HANDLE, raw, raw[:-1], b_start, b_end, c_start, c_end, line_no)

        if upper.startswith("REF=") and len(raw) > 4:
            return LexToken(TokenKind.REF_TAG, raw, raw[4:], b_start, b_end, c_start, c_end, line_no)

        if upper in TWO_WAY_WORDS:
            return LexToken(TokenKind.SIDE_TWO_WAY, raw, upper, b_start, b_end, c_start, c_end, line_no)

        if upper in ACTION_WORDS:
            norm = "CANCEL" if upper == "CXL" else ("AMEND" if upper in {"MOD", "MODIFY"} else upper)
            return LexToken(TokenKind.ACTION, raw, norm, b_start, b_end, c_start, c_end, line_no)

        if upper in BUY_WORDS:
            return LexToken(TokenKind.SIDE, raw, "BUY", b_start, b_end, c_start, c_end, line_no)

        if upper in SELL_WORDS:
            return LexToken(TokenKind.SIDE, raw, "SELL", b_start, b_end, c_start, c_end, line_no)

        if PAIR_SLASH_RE.match(raw):
            return LexToken(TokenKind.PAIR, raw, upper, b_start, b_end, c_start, c_end, line_no)

        if len(upper) == 6 and upper.isalpha() and upper[:3] in KNOWN_ISO_CURRENCIES and upper[3:] in KNOWN_ISO_CURRENCIES:
            return LexToken(
                TokenKind.PAIR,
                raw,
                f"{upper[:3]}/{upper[3:]}",
                b_start,
                b_end,
                c_start,
                c_end,
                line_no,
            )

        if self._expect_tenor and upper in TENOR_WORDS:
            norm = "SPOT" if upper == "SP" else upper
            self._expect_tenor = False
            return LexToken(TokenKind.TENOR, raw, norm, b_start, b_end, c_start, c_end, line_no)

        if upper in {"SPOT", "TOM"}:
            return LexToken(TokenKind.TENOR, raw, upper, b_start, b_end, c_start, c_end, line_no)

        if upper in SCALE_UNITS:
            return LexToken(TokenKind.SCALE_UNIT, raw, SCALE_UNITS[upper], b_start, b_end, c_start, c_end, line_no)

        return LexToken(TokenKind.REMARK, raw, raw, b_start, b_end, c_start, c_end, line_no)

    def _classify_number(self, raw: str, chars: list[DecodedChar]) -> LexToken:
        b_start, b_end, c_start, c_end, line_no = self._span(chars)
        upper = raw.upper()

        if upper in TWO_WAY_WORDS:
            self._expect_tenor = False
            return LexToken(TokenKind.SIDE_TWO_WAY, raw, upper, b_start, b_end, c_start, c_end, line_no)

        if self._expect_tenor and upper in TENOR_WORDS:
            self._expect_tenor = False
            return LexToken(TokenKind.TENOR, raw, upper, b_start, b_end, c_start, c_end, line_no)

        if upper in {"1W", "2W", "3W", "1Y", "2Y"}:
            return LexToken(TokenKind.TENOR, raw, upper, b_start, b_end, c_start, c_end, line_no)

        match = NUM_WITH_SUFFIX_RE.match(raw)
        if not match:
            return LexToken(
                TokenKind.MALFORMED_AMOUNT,
                raw,
                raw,
                b_start,
                b_end,
                c_start,
                c_end,
                line_no,
                error_detail="unexpected characters inside numeric token",
            )

        num_part, suffix_part = match.group(1), match.group(2).upper()
        if suffix_part and suffix_part not in SCALE_UNITS:
            return LexToken(
                TokenKind.MALFORMED_AMOUNT,
                raw,
                raw,
                b_start,
                b_end,
                c_start,
                c_end,
                line_no,
                error_detail=f"unsupported numeric suffix '{suffix_part}'",
            )

        if "," in num_part:
            if not COMMA_NUM_RE.match(num_part):
                return LexToken(
                    TokenKind.MALFORMED_AMOUNT,
                    raw,
                    raw,
                    b_start,
                    b_end,
                    c_start,
                    c_end,
                    line_no,
                    error_detail="invalid thousands comma grouping",
                )
        else:
            if not PLAIN_NUM_RE.match(num_part):
                return LexToken(
                    TokenKind.MALFORMED_AMOUNT,
                    raw,
                    raw,
                    b_start,
                    b_end,
                    c_start,
                    c_end,
                    line_no,
                    error_detail="invalid decimal numeric syntax",
                )

        clean_digits = num_part.replace(",", "")
        norm_suffix = SCALE_UNITS[suffix_part] if suffix_part else ""
        normalized = f"{clean_digits}{norm_suffix}"
        return LexToken(TokenKind.AMOUNT, raw, normalized, b_start, b_end, c_start, c_end, line_no)

    def _classify_cjk(self, raw: str, chars: list[DecodedChar]) -> LexToken:
        b_start, b_end, c_start, c_end, line_no = self._span(chars)
        if raw in BUY_WORDS:
            return LexToken(TokenKind.SIDE, raw, "BUY", b_start, b_end, c_start, c_end, line_no)
        if raw in SELL_WORDS:
            return LexToken(TokenKind.SIDE, raw, "SELL", b_start, b_end, c_start, c_end, line_no)
        return LexToken(TokenKind.REMARK, raw, raw, b_start, b_end, c_start, c_end, line_no)

    def _classify_bracket(self, raw: str, chars: list[DecodedChar], closed: bool) -> LexToken:
        b_start, b_end, c_start, c_end, line_no = self._span(chars)
        if not closed or self._bracket_overflow:
            detail = "bracket nesting depth exceeded" if self._bracket_overflow else "unclosed bracket tag"
            return LexToken(TokenKind.BRACKET_ERROR, raw, raw, b_start, b_end, c_start, c_end, line_no, detail)
        inner = raw[1:-1].strip()
        if inner.upper().startswith("REF=") and len(inner) > 4:
            return LexToken(TokenKind.REF_TAG, raw, inner[4:].strip(), b_start, b_end, c_start, c_end, line_no)
        return LexToken(TokenKind.TRADER_HANDLE, raw, inner, b_start, b_end, c_start, c_end, line_no)

    def _flush_buffer(self, tokens: list[LexToken], bracket_closed: bool = False) -> None:
        if not self._buf:
            self._state = LexerState.IDLE
            self._num_has_letters = False
            self._bracket_depth = 0
            self._bracket_overflow = False
            return

        raw = "".join(dc.char for dc in self._buf)
        chars = list(self._buf)
        state = self._state
        self._buf.clear()
        self._state = LexerState.IDLE
        self._num_has_letters = False

        if state == LexerState.WORD:
            tokens.append(self._classify_word(raw, chars))
        elif state == LexerState.NUMBER:
            tokens.append(self._classify_number(raw, chars))
        elif state == LexerState.LEADING_COMMA:
            b_start, b_end, c_start, c_end, line_no = self._span(chars)
            tokens.append(LexToken(TokenKind.PUNCT, raw, raw, b_start, b_end, c_start, c_end, line_no))
        elif state == LexerState.CJK:
            tokens.append(self._classify_cjk(raw, chars))
        elif state == LexerState.BRACKET:
            tokens.append(self._classify_bracket(raw, chars, closed=bracket_closed))
            self._bracket_depth = 0
            self._bracket_overflow = False
        elif state == LexerState.QUOTED:
            b_start, b_end, c_start, c_end, line_no = self._span(chars)
            inner = raw[1:-1] if len(raw) >= 2 and raw.endswith('"') else raw[1:]
            tokens.append(LexToken(TokenKind.REMARK, raw, inner, b_start, b_end, c_start, c_end, line_no))

    def _start_char(self, dc: DecodedChar, tokens: list[LexToken]) -> None:
        ch = dc.char
        if ch in {" ", "\t"}:
            return
        if ch in {"\n", ";"}:
            self._expect_tenor = False
            tokens.append(self._make_single_token(TokenKind.TURN_END, dc, ch))
            return
        if ch == "\ufffd":
            tokens.append(
                self._make_single_token(
                    TokenKind.DECODE_ERROR,
                    dc,
                    ch,
                    error_detail="UTF-8 replacement character",
                )
            )
            return
        if ch == "@":
            self._expect_tenor = True
            tokens.append(self._make_single_token(TokenKind.AT_SIGN, dc, "@"))
            return
        if ch in CURRENCY_SYMBOLS:
            tokens.append(self._make_single_token(TokenKind.CURRENCY_SYMBOL, dc, CURRENCY_SYMBOLS[ch]))
            return
        if ch == "[":
            self._state = LexerState.BRACKET
            self._bracket_depth = 1
            self._bracket_overflow = self._bracket_depth > self._config.max_bracket_depth
            self._buf.append(dc)
            return
        if ch == '"':
            self._state = LexerState.QUOTED
            self._buf.append(dc)
            return
        if ch == ",":
            self._state = LexerState.LEADING_COMMA
            self._buf.append(dc)
            return
        if "0" <= ch <= "9":
            self._state = LexerState.NUMBER
            self._num_has_letters = False
            self._buf.append(dc)
            return
        if _is_ascii_word_start(ch):
            self._state = LexerState.WORD
            self._buf.append(dc)
            return
        if _is_cjk(ch):
            self._state = LexerState.CJK
            self._buf.append(dc)
            return
        tokens.append(self._make_single_token(TokenKind.PUNCT, dc, ch))

    def feed_chars(self, chars: list[DecodedChar]) -> list[LexToken]:
        tokens: list[LexToken] = []
        for dc in chars:
            ch = dc.char
            if self._state == LexerState.IDLE:
                self._start_char(dc, tokens)
                continue

            if self._state == LexerState.LEADING_COMMA:
                if "0" <= ch <= "9":
                    self._state = LexerState.NUMBER
                    self._num_has_letters = False
                    self._buf.append(dc)
                else:
                    self._flush_buffer(tokens)
                    self._start_char(dc, tokens)
                continue

            if self._state == LexerState.NUMBER:
                if not self._num_has_letters and (("0" <= ch <= "9") or ch in {",", "."}):
                    if len(self._buf) < self._config.max_token_chars:
                        self._buf.append(dc)
                    continue
                if ("A" <= ch <= "Z") or ("a" <= ch <= "z"):
                    self._num_has_letters = True
                    if len(self._buf) < self._config.max_token_chars:
                        self._buf.append(dc)
                    continue
                self._flush_buffer(tokens)
                self._start_char(dc, tokens)
                continue

            if self._state == LexerState.WORD:
                if _is_ascii_word_cont(ch):
                    if len(self._buf) < self._config.max_token_chars:
                        self._buf.append(dc)
                    continue
                self._flush_buffer(tokens)
                self._start_char(dc, tokens)
                continue

            if self._state == LexerState.CJK:
                if _is_cjk(ch):
                    if len(self._buf) < self._config.max_token_chars:
                        self._buf.append(dc)
                    continue
                self._flush_buffer(tokens)
                self._start_char(dc, tokens)
                continue

            if self._state == LexerState.BRACKET:
                if ch in {"\n", ";"}:
                    self._flush_buffer(tokens, bracket_closed=False)
                    self._start_char(dc, tokens)
                    continue
                if len(self._buf) < self._config.max_token_chars:
                    self._buf.append(dc)
                if ch == "[":
                    self._bracket_depth += 1
                    if self._bracket_depth > self._config.max_bracket_depth:
                        self._bracket_overflow = True
                elif ch == "]":
                    self._bracket_depth -= 1
                    if self._bracket_depth <= 0:
                        self._flush_buffer(tokens, bracket_closed=True)
                continue

            if self._state == LexerState.QUOTED:
                if ch == "\n":
                    self._flush_buffer(tokens)
                    self._start_char(dc, tokens)
                    continue
                if len(self._buf) < self._config.max_token_chars:
                    self._buf.append(dc)
                if ch == '"':
                    self._flush_buffer(tokens)
                continue

        return tokens

    def flush_eof(self) -> list[LexToken]:
        tokens: list[LexToken] = []
        self._flush_buffer(tokens, bracket_closed=False)
        self._expect_tenor = False
        return tokens
