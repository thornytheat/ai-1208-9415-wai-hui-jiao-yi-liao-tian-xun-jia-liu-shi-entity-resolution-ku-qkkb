from __future__ import annotations

from fx_rfq_stream.desk_blotter.contracts import SpecVersionSnapshot
from fx_rfq_stream.quote_lexer.contracts import LexToken, TokenKind

from .contracts import DraftRfqIntent, FsmConfig, FsmMetrics, RfqAction


class RfqStateMachine:
    """Turn-oriented FX chat RFQ state machine.

    Assembles multi-token draft intents per chat line/turn, binds deferred
    shorthand scale units (e.g. '2.5' + 'mio'), tracks AMEND/CANCEL actions,
    stamps the desk's observed pair-spec version, and enforces strict per-turn
    token, character, and nesting bounds with automatic next-turn resync.
    """

    def __init__(
        self,
        desk_id: str,
        spec_version: int = 1,
        config: FsmConfig | None = None,
    ) -> None:
        self._desk_id = desk_id
        self._config = config or FsmConfig()
        self._active_spec_version = spec_version
        self._turn_seq = 0
        self._metrics = FsmMetrics(desk_id=desk_id, active_spec_version=spec_version)
        self._reset_turn()

    def _reset_turn(self) -> None:
        self._tokens: list[LexToken] = []
        self._pending_chars = 0
        self._overflowed = False
        self._overflow_reason = ""
        self._turn_spec_version = self._active_spec_version
        self._byte_start: int | None = None
        self._byte_end = 0
        self._char_start: int | None = None
        self._char_end = 0

    def update_spec_version(self, snapshot: SpecVersionSnapshot) -> None:
        self._active_spec_version = snapshot.version
        self._metrics.active_spec_version = snapshot.version
        if not self._tokens:
            self._turn_spec_version = snapshot.version

    @property
    def active_spec_version(self) -> int:
        return self._active_spec_version

    @property
    def turn_seq(self) -> int:
        return self._turn_seq

    def has_pending_turn(self) -> bool:
        return bool(self._tokens)

    def metrics(self) -> FsmMetrics:
        return FsmMetrics(
            desk_id=self._metrics.desk_id,
            completed_turns=self._metrics.completed_turns,
            truncated_eof_turns=self._metrics.truncated_eof_turns,
            oversized_turns=self._metrics.oversized_turns,
            amend_turns=self._metrics.amend_turns,
            cancel_turns=self._metrics.cancel_turns,
            active_spec_version=self._active_spec_version,
            pending_tokens=len(self._tokens),
            pending_chars=self._pending_chars,
            last_byte_end=self._metrics.last_byte_end,
        )

    def _assemble_draft(self, eof_truncated: bool) -> DraftRfqIntent:
        self._turn_seq += 1
        tokens = self._tokens
        byte_start = self._byte_start if self._byte_start is not None else 0
        byte_end = self._byte_end
        char_start = self._char_start if self._char_start is not None else 0
        char_end = self._char_end

        trader_handle = ""
        action = RfqAction.NEW
        sides: list[str] = []
        has_two_way = False
        pairs: list[str] = []
        currency_prefix = ""
        pending_currency_prefix = ""
        amount_raw = ""
        amount_normalized = ""
        malformed_amount_raw = ""
        malformed_amount_detail = ""
        tenor = ""
        saw_at = False
        tenor_missing_after_at = False
        unsupported_tenor_raw = ""
        ref_id = ""
        remarks_parts: list[str] = []
        has_decode_error = False
        bracket_error_reason = ""

        idx = 0
        while idx < len(tokens):
            tok = tokens[idx]
            kind = tok.kind

            if kind == TokenKind.DECODE_ERROR:
                has_decode_error = True
                idx += 1
                continue

            if kind == TokenKind.BRACKET_ERROR:
                bracket_error_reason = tok.error_detail or "malformed bracket expression"
                idx += 1
                continue

            if kind == TokenKind.TRADER_HANDLE and not trader_handle:
                trader_handle = tok.normalized
                idx += 1
                continue

            if kind == TokenKind.ACTION:
                if tok.normalized == "AMEND":
                    action = RfqAction.AMEND
                elif tok.normalized == "CANCEL":
                    action = RfqAction.CANCEL
                else:
                    action = RfqAction.NEW
                idx += 1
                continue

            if kind == TokenKind.SIDE:
                sides.append(tok.normalized)
                idx += 1
                continue

            if kind == TokenKind.SIDE_TWO_WAY:
                has_two_way = True
                idx += 1
                continue

            if kind == TokenKind.PAIR:
                pairs.append(tok.normalized)
                idx += 1
                continue

            if kind == TokenKind.CURRENCY_SYMBOL:
                pending_currency_prefix = tok.normalized
                idx += 1
                continue

            if kind == TokenKind.MALFORMED_AMOUNT:
                if not malformed_amount_raw:
                    malformed_amount_raw = tok.raw
                    malformed_amount_detail = tok.error_detail
                if pending_currency_prefix and not currency_prefix:
                    currency_prefix = pending_currency_prefix
                    pending_currency_prefix = ""
                idx += 1
                continue

            if kind == TokenKind.AMOUNT:
                if not amount_normalized:
                    amount_raw = tok.raw
                    amount_normalized = tok.normalized
                    if pending_currency_prefix:
                        currency_prefix = pending_currency_prefix
                        pending_currency_prefix = ""
                    # Bind space-separated shorthand unit (e.g. '2.5' + 'mio') when amount has no suffix yet
                    if (
                        amount_normalized
                        and amount_normalized[-1].isdigit()
                        and idx + 1 < len(tokens)
                        and tokens[idx + 1].kind == TokenKind.SCALE_UNIT
                    ):
                        unit_tok = tokens[idx + 1]
                        amount_raw = f"{amount_raw} {unit_tok.raw}"
                        amount_normalized = f"{amount_normalized}{unit_tok.normalized}"
                        idx += 2
                        continue
                else:
                    remarks_parts.append(tok.raw)
                idx += 1
                continue

            if kind == TokenKind.AT_SIGN:
                saw_at = True
                if idx + 1 < len(tokens):
                    nxt = tokens[idx + 1]
                    if nxt.kind == TokenKind.TENOR:
                        tenor = nxt.normalized
                        saw_at = False
                        idx += 2
                        continue
                    if nxt.kind in {TokenKind.REMARK, TokenKind.AMOUNT, TokenKind.MALFORMED_AMOUNT}:
                        unsupported_tenor_raw = nxt.raw
                        saw_at = False
                        idx += 2
                        continue
                tenor_missing_after_at = True
                idx += 1
                continue

            if kind == TokenKind.TENOR:
                if not tenor:
                    tenor = tok.normalized
                saw_at = False
                idx += 1
                continue

            if kind == TokenKind.REF_TAG:
                if not ref_id:
                    ref_id = tok.normalized
                idx += 1
                continue

            if kind in {TokenKind.REMARK, TokenKind.SCALE_UNIT}:
                remarks_parts.append(tok.normalized)
                idx += 1
                continue

            idx += 1

        if saw_at and not tenor and not unsupported_tenor_raw:
            tenor_missing_after_at = True

        turn_limit_exceeded = self._overflowed or bool(bracket_error_reason)
        limit_reason = self._overflow_reason or bracket_error_reason

        raw_excerpt = " ".join(t.raw for t in tokens[:24])[:240]
        primary_pair = pairs[0] if pairs else ""
        extra_pairs = tuple(pairs[1:]) if len(pairs) > 1 else ()

        self._metrics.completed_turns += 1
        self._metrics.last_byte_end = max(self._metrics.last_byte_end, byte_end)
        if eof_truncated:
            self._metrics.truncated_eof_turns += 1
        if turn_limit_exceeded:
            self._metrics.oversized_turns += 1
        if action == RfqAction.AMEND:
            self._metrics.amend_turns += 1
        elif action == RfqAction.CANCEL:
            self._metrics.cancel_turns += 1

        return DraftRfqIntent(
            desk_id=self._desk_id,
            turn_seq=self._turn_seq,
            spec_version=self._turn_spec_version,
            trader_handle=trader_handle,
            action=action,
            sides_seen=tuple(sides),
            has_two_way=has_two_way,
            pair=primary_pair,
            extra_pairs=extra_pairs,
            currency_prefix=currency_prefix,
            amount_raw=amount_raw,
            amount_normalized=amount_normalized,
            malformed_amount_raw=malformed_amount_raw,
            malformed_amount_detail=malformed_amount_detail,
            tenor=tenor,
            tenor_missing_after_at=tenor_missing_after_at,
            unsupported_tenor_raw=unsupported_tenor_raw,
            ref_id=ref_id,
            remarks=" ".join(remarks_parts).strip(),
            raw_excerpt=raw_excerpt,
            byte_start=byte_start,
            byte_end=byte_end,
            char_start=char_start,
            char_end=char_end,
            eof_truncated=eof_truncated,
            turn_limit_exceeded=turn_limit_exceeded,
            limit_reason=limit_reason,
            has_decode_error=has_decode_error,
            token_count=len(tokens),
        )

    def feed_tokens(self, tokens: list[LexToken]) -> list[DraftRfqIntent]:
        drafts: list[DraftRfqIntent] = []
        for tok in tokens:
            if tok.kind == TokenKind.TURN_END:
                if self._tokens:
                    self._byte_end = max(self._byte_end, tok.byte_end)
                    self._char_end = max(self._char_end, tok.char_end)
                    drafts.append(self._assemble_draft(eof_truncated=False))
                self._reset_turn()
                continue

            if not self._tokens:
                self._turn_spec_version = self._active_spec_version
                self._byte_start = tok.byte_start
                self._char_start = tok.char_start
            self._byte_end = max(self._byte_end, tok.byte_end)
            self._char_end = max(self._char_end, tok.char_end)

            if self._overflowed:
                continue

            next_chars = self._pending_chars + len(tok.raw)
            if len(self._tokens) >= self._config.max_tokens_per_turn:
                self._overflowed = True
                self._overflow_reason = (
                    f"turn exceeded max_tokens_per_turn={self._config.max_tokens_per_turn}"
                )
                continue
            if next_chars > self._config.max_pending_chars:
                self._overflowed = True
                self._overflow_reason = (
                    f"turn exceeded max_pending_chars={self._config.max_pending_chars}"
                )
                continue

            self._tokens.append(tok)
            self._pending_chars = next_chars

        return drafts

    def flush_eof(self) -> list[DraftRfqIntent]:
        if not self._tokens:
            return []
        draft = self._assemble_draft(eof_truncated=self._config.require_turn_delimiter)
        self._reset_turn()
        return [draft]
