from __future__ import annotations

from decimal import Decimal, InvalidOperation, ROUND_HALF_EVEN
import hashlib
import re

from fx_rfq_stream.ambiguous_quotes.contracts import QuarantineErrorCode
from fx_rfq_stream.desk_blotter.contracts import SpecVersionSnapshot
from fx_rfq_stream.rfq_fsm.contracts import DraftRfqIntent, RfqAction

from .contracts import (
    DecisionStatus,
    GuardDecision,
    GuardPolicyConfig,
    NormalizedRfq,
    QuarantineCandidate,
)

SCALE_MULTIPLIERS: dict[str, Decimal] = {
    "": Decimal("1"),
    "K": Decimal("1000"),
    "M": Decimal("1000000"),
    "B": Decimal("1000000000"),
}

NORMALIZED_AMOUNT_RE = re.compile(r"^(\d+(?:\.\d+)?)([KMB])?$")
QUANTIZE_TWO_DP = Decimal("0.01")


def parse_decimal_notional(normalized_amount: str) -> Decimal:
    """Converts a lexer-normalized amount string to exact Decimal notional."""
    text = normalized_amount.strip().upper()
    match = NORMALIZED_AMOUNT_RE.match(text)
    if not match:
        raise ValueError(f"invalid normalized amount '{normalized_amount}'")
    digits_part = match.group(1)
    scale_part = match.group(2) or ""
    try:
        base_value = Decimal(digits_part)
    except InvalidOperation as exc:
        raise ValueError(f"decimal conversion failed for '{normalized_amount}'") from exc
    if base_value <= Decimal("0"):
        raise ValueError("notional amount must be strictly positive")
    scaled = base_value * SCALE_MULTIPLIERS[scale_part]
    return scaled.quantize(QUANTIZE_TWO_DP, rounding=ROUND_HALF_EVEN)


class NotionalGuardService:
    """Full-intent validation & Decimal notional guard for FX RFQ drafts.

    Evaluates complete draft intents against the active currency-pair spec
    version without early-emitting partial quotes. Rejects stale spec versions,
    halted pairs, malformed comma groupings, two-way chatter, inverted/unknown
    pairs, currency prefix mismatches, unsupported tenors, truncated EOF turns,
    and desk notional ceiling breaches.
    """

    def __init__(self, config: GuardPolicyConfig | None = None) -> None:
        self._config = config or GuardPolicyConfig()

    def _quarantine(
        self,
        draft: DraftRfqIntent,
        code: QuarantineErrorCode,
        reason: str,
    ) -> GuardDecision:
        return GuardDecision(
            status=DecisionStatus.QUARANTINED,
            quarantine=QuarantineCandidate(
                desk_id=draft.desk_id,
                turn_seq=draft.turn_seq,
                error_code=code,
                reason=reason,
                raw_excerpt=draft.raw_excerpt,
                byte_offset=draft.byte_start,
                spec_version=draft.spec_version,
                resync_anchor=draft.byte_end,
            ),
        )

    def _compute_idempotency_key(
        self,
        *,
        desk_id: str,
        turn_seq: int,
        ref_id: str,
        action: str,
        side: str,
        pair: str,
        notional: Decimal,
        tenor: str,
        spec_version: int,
    ) -> str:
        canonical = "|".join(
            [
                desk_id,
                str(turn_seq),
                ref_id,
                action,
                side,
                pair,
                str(notional),
                tenor,
                str(spec_version),
            ]
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]

    def evaluate(
        self,
        draft: DraftRfqIntent,
        active_snapshot: SpecVersionSnapshot,
        min_allowed_version: int = 1,
    ) -> GuardDecision:
        # 1. Hard structural / encoding / EOF safeguards first
        if draft.has_decode_error:
            return self._quarantine(
                draft,
                QuarantineErrorCode.UTF8_DECODE_ERROR,
                "invalid UTF-8 byte sequence detected inside chat turn",
            )

        if draft.turn_limit_exceeded:
            return self._quarantine(
                draft,
                QuarantineErrorCode.TURN_LIMIT_EXCEEDED,
                draft.limit_reason or "turn exceeded structural parser bounds",
            )

        if draft.eof_truncated:
            return self._quarantine(
                draft,
                QuarantineErrorCode.TRUNCATED_EOF_INTENT,
                "stream ended at EOF before turn delimiter; partial intent withheld",
            )

        # 2. Version propagation fence check
        required_version = max(active_snapshot.version, min_allowed_version)
        if self._config.strict_version_match and draft.spec_version < required_version:
            return self._quarantine(
                draft,
                QuarantineErrorCode.STALE_SPEC_VERSION,
                (
                    f"draft stamped with spec_version={draft.spec_version} is stale "
                    f"(active={required_version})"
                ),
            )

        # 3. Malformed comma grouping / amount syntax check
        if draft.malformed_amount_raw:
            return self._quarantine(
                draft,
                QuarantineErrorCode.MALFORMED_THOUSANDS_GROUPING,
                (
                    f"malformed amount '{draft.malformed_amount_raw}': "
                    f"{draft.malformed_amount_detail or 'invalid numeric grouping'}"
                ),
            )

        # 4. Unambiguous side check
        unique_sides = set(draft.sides_seen)
        if draft.has_two_way or len(unique_sides) > 1:
            return self._quarantine(
                draft,
                QuarantineErrorCode.AMBIGUOUS_TWO_WAY,
                "ambiguous two-way or conflicting BUY/SELL direction in single turn",
            )

        # 5. Pair canonicalization, inverted pair & halt check
        if not draft.pair:
            if draft.action == RfqAction.CANCEL and draft.ref_id and self._config.allow_cancel_without_amount:
                side_val = next(iter(unique_sides), "CANCEL")
                idem = self._compute_idempotency_key(
                    desk_id=draft.desk_id,
                    turn_seq=draft.turn_seq,
                    ref_id=draft.ref_id,
                    action=draft.action.value,
                    side=side_val,
                    pair="N/A",
                    notional=Decimal("0.00"),
                    tenor="N/A",
                    spec_version=active_snapshot.version,
                )
                return GuardDecision(
                    status=DecisionStatus.ACCEPTED,
                    rfq=NormalizedRfq(
                        idempotency_key=idem,
                        desk_id=draft.desk_id,
                        turn_seq=draft.turn_seq,
                        trader_handle=draft.trader_handle,
                        ref_id=draft.ref_id,
                        action=draft.action.value,
                        side=side_val,
                        pair="N/A",
                        base_ccy="N/A",
                        quote_ccy="N/A",
                        notional=Decimal("0.00"),
                        tenor="N/A",
                        spec_version=active_snapshot.version,
                        byte_start=draft.byte_start,
                        byte_end=draft.byte_end,
                        remarks=draft.remarks,
                    ),
                )
            return self._quarantine(
                draft,
                QuarantineErrorCode.INCOMPLETE_INTENT,
                "missing ISO currency pair in chat turn",
            )

        if draft.extra_pairs and any(p != draft.pair for p in draft.extra_pairs):
            return self._quarantine(
                draft,
                QuarantineErrorCode.AMBIGUOUS_TWO_WAY,
                f"conflicting currency pairs in turn: {draft.pair} vs {draft.extra_pairs[0]}",
            )

        pair_spec = active_snapshot.get_pair(draft.pair)
        if pair_spec is None:
            canonical = active_snapshot.inverted_match(draft.pair)
            if canonical is not None:
                return self._quarantine(
                    draft,
                    QuarantineErrorCode.INVERTED_PAIR,
                    f"inverted market pair '{draft.pair}' (canonical is '{canonical}')",
                )
            return self._quarantine(
                draft,
                QuarantineErrorCode.UNKNOWN_PAIR,
                f"unregistered currency pair '{draft.pair}' in spec v{active_snapshot.version}",
            )

        if pair_spec.halted:
            return self._quarantine(
                draft,
                QuarantineErrorCode.PAIR_HALTED,
                f"currency pair '{pair_spec.pair}' is halted in spec v{active_snapshot.version}",
            )

        # 6. Action / side / amount completeness
        if draft.action == RfqAction.CANCEL and self._config.allow_cancel_without_amount and not draft.amount_normalized:
            if not draft.ref_id:
                return self._quarantine(
                    draft,
                    QuarantineErrorCode.INCOMPLETE_INTENT,
                    "CANCEL turn requires ref_id",
                )
            side_val = next(iter(unique_sides), "CANCEL")
            tenor_val = draft.tenor or self._config.default_tenor
            idem = self._compute_idempotency_key(
                desk_id=draft.desk_id,
                turn_seq=draft.turn_seq,
                ref_id=draft.ref_id,
                action=draft.action.value,
                side=side_val,
                pair=pair_spec.pair,
                notional=Decimal("0.00"),
                tenor=tenor_val,
                spec_version=active_snapshot.version,
            )
            return GuardDecision(
                status=DecisionStatus.ACCEPTED,
                rfq=NormalizedRfq(
                    idempotency_key=idem,
                    desk_id=draft.desk_id,
                    turn_seq=draft.turn_seq,
                    trader_handle=draft.trader_handle,
                    ref_id=draft.ref_id,
                    action=draft.action.value,
                    side=side_val,
                    pair=pair_spec.pair,
                    base_ccy=pair_spec.base_ccy,
                    quote_ccy=pair_spec.quote_ccy,
                    notional=Decimal("0.00"),
                    tenor=tenor_val,
                    spec_version=active_snapshot.version,
                    byte_start=draft.byte_start,
                    byte_end=draft.byte_end,
                    remarks=draft.remarks,
                ),
            )

        if not unique_sides:
            return self._quarantine(
                draft,
                QuarantineErrorCode.INCOMPLETE_INTENT,
                "missing trade direction (BUY/SELL/BID/OFFER)",
            )
        side_val = next(iter(unique_sides))

        if not draft.amount_normalized:
            return self._quarantine(
                draft,
                QuarantineErrorCode.INCOMPLETE_INTENT,
                "missing notional amount in RFQ turn",
            )

        # 7. Currency symbol prefix verification
        if (
            self._config.require_currency_prefix_match
            and draft.currency_prefix
            and draft.currency_prefix != pair_spec.base_ccy
        ):
            return self._quarantine(
                draft,
                QuarantineErrorCode.CURRENCY_PREFIX_MISMATCH,
                (
                    f"currency symbol '{draft.currency_prefix}' does not match "
                    f"base currency '{pair_spec.base_ccy}' of {pair_spec.pair}"
                ),
            )

        # 8. Exact Decimal notional parsing & limit checks
        try:
            notional = parse_decimal_notional(draft.amount_normalized)
        except ValueError as exc:
            return self._quarantine(
                draft,
                QuarantineErrorCode.MALFORMED_THOUSANDS_GROUPING,
                str(exc),
            )

        if notional < pair_spec.min_notional:
            return self._quarantine(
                draft,
                QuarantineErrorCode.NOTIONAL_BELOW_MIN,
                f"notional {notional} below min_notional {pair_spec.min_notional} for {pair_spec.pair}",
            )
        if notional > pair_spec.max_notional:
            return self._quarantine(
                draft,
                QuarantineErrorCode.NOTIONAL_LIMIT_EXCEEDED,
                f"notional {notional} exceeds max_notional {pair_spec.max_notional} for {pair_spec.pair}",
            )

        # 9. Tenor verification
        if draft.tenor_missing_after_at or draft.unsupported_tenor_raw:
            bad = draft.unsupported_tenor_raw or "<empty>"
            return self._quarantine(
                draft,
                QuarantineErrorCode.UNSUPPORTED_TENOR,
                f"invalid tenor '{bad}' after '@' delimiter",
            )
        tenor_val = draft.tenor or self._config.default_tenor
        if tenor_val not in pair_spec.allowed_tenors:
            return self._quarantine(
                draft,
                QuarantineErrorCode.UNSUPPORTED_TENOR,
                f"tenor '{tenor_val}' not allowed for {pair_spec.pair}",
            )

        ref_id = draft.ref_id or f"AUTO-{draft.desk_id.upper()}-{draft.turn_seq:04d}"
        idem = self._compute_idempotency_key(
            desk_id=draft.desk_id,
            turn_seq=draft.turn_seq,
            ref_id=ref_id,
            action=draft.action.value,
            side=side_val,
            pair=pair_spec.pair,
            notional=notional,
            tenor=tenor_val,
            spec_version=active_snapshot.version,
        )
        return GuardDecision(
            status=DecisionStatus.ACCEPTED,
            rfq=NormalizedRfq(
                idempotency_key=idem,
                desk_id=draft.desk_id,
                turn_seq=draft.turn_seq,
                trader_handle=draft.trader_handle,
                ref_id=ref_id,
                action=draft.action.value,
                side=side_val,
                pair=pair_spec.pair,
                base_ccy=pair_spec.base_ccy,
                quote_ccy=pair_spec.quote_ccy,
                notional=notional,
                tenor=tenor_val,
                spec_version=active_snapshot.version,
                byte_start=draft.byte_start,
                byte_end=draft.byte_end,
                remarks=draft.remarks,
            ),
        )
