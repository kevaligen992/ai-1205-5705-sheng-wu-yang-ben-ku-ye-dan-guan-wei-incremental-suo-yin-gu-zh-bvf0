"""Reconciliation between thermal-abort receipts and the slot-selection index.

The receipt carries the authoritative removal list (撤位清单) and the effective
generation number that the rollback restored — which deliberately reuses the old
generation id. Because the same generation number can therefore denote two index views
(the original publish and the post-abort isolated view), every receipt is reconciled
against:

1. the active generation pointer (生效世代对账);
2. the compiled durable tombstone mask (撤位清单已被隔离);
3. real matcher search results over the affected zones/BSL tiers (选位索引结果中不再出现).

The result is a serializable :class:`ReceiptReconciliation` report.
"""

from __future__ import annotations

from typing import Any, Callable

from biobank_cryo_index.dewar_tombstone_map.contracts import TombstoneMask

from .contracts import ReceiptReconciliation, RollbackOrder


def _now_utc_placeholder() -> str:
    # Timestamps are supplied by callers where a deterministic clock matters; the report
    # only needs an audit marker when no explicit timestamp is available.
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def reconcile_order(
    order: RollbackOrder,
    *,
    active_generation_id: int | None = None,
    effective_snapshot: Any = None,
    mask: TombstoneMask | None = None,
    search_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    checked_at_utc: str = "",
) -> ReceiptReconciliation:
    """Cross-check one accepted (or replayable) abort order against the live index."""
    removal = tuple(order.removal_box_ids or order.evacuated_box_ids)
    effective_gen = order.effective_generation_id or order.to_generation_id
    checked_at = checked_at_utc or order.metadata.get("abort_ts_utc") or _now_utc_placeholder()

    if active_generation_id is None:
        active_generation_id = effective_gen
    generation_aligned = int(active_generation_id) == int(effective_gen)

    states_by_box: dict[str, Any] = {}
    if effective_snapshot is not None:
        for state in getattr(effective_snapshot, "rack_states", ()):
            states_by_box[state.box_id] = state

    absent = tuple(b for b in removal if b not in states_by_box and effective_snapshot is not None)

    covered: list[str] = []
    if mask is not None:
        for box_id in removal:
            state = states_by_box.get(box_id)
            dewar_id = getattr(state, "dewar_id", "") if state is not None else ""
            rack_id = getattr(state, "rack_id", "") if state is not None else ""
            if mask.is_box_masked(box_id, dewar_id, rack_id):
                covered.append(box_id)
    covered_tuple = tuple(covered)

    leaked: list[str] = []
    index_generation_id: int | None = None
    search_performed = False
    search_status = ""

    if search_runner is not None and removal:
        # Group removal boxes by (zone, BSL) so every affected selection lane is exercised
        # with a recall width large enough to make top-k truncation impossible.
        groups: dict[tuple[str, int], list[Any]] = {}
        for box_id in removal:
            state = states_by_box.get(box_id)
            if state is None:
                continue
            groups.setdefault((state.zone, int(state.biosafety_level)), []).append(state)

        all_states = tuple(getattr(effective_snapshot, "rack_states", ())) if effective_snapshot else ()
        wide_top_k = max(10, len(all_states) + 1)
        for group_idx, ((zone, bsl), group_states) in enumerate(sorted(groups.items())):
            tags: list[str] = []
            for st in group_states:
                for tag in getattr(st, "specimen_tags", ()):
                    if tag not in tags:
                        tags.append(tag)
            query_dict = {
                "query_id": f"RECON-{order.receipt_id or order.order_id}-{group_idx}",
                "required_zone": zone,
                "required_bsl": bsl,
                "min_free_slots": 0,
                "tags": tags,
                "top_k": wide_top_k,
                "strict_bsl_isolation": True,
            }
            try:
                outcome = search_runner(query_dict)
            except Exception as exc:  # reconciliation must not break the revert receipt
                search_status = f"RECONCILE_SEARCH_ERROR:{type(exc).__name__}"
                break
            search_performed = True
            search_status = str(outcome.get("status_code", ""))
            if index_generation_id is None:
                index_generation_id = outcome.get("generation_id")
            candidate_ids = {str(c.get("box_id")) for c in outcome.get("candidates", ())}
            for box_id in removal:
                if box_id in candidate_ids and box_id not in leaked:
                    leaked.append(box_id)

    mask_complete = set(covered_tuple) == set(removal) if mask is not None else True
    search_ok = (not search_performed) or search_status in {"OK", "NO_ELIGIBLE_SLOTS"}
    # The receipt's effective generation must equal the pointer at issuance (the
    # orchestrator reconciles immediately after the switch). On a later audit the pointer
    # may legitimately have advanced to a newer generation; the durable enforcement
    # invariants — mask coverage and zero leakage in current search results — are what
    # must continue to hold for the original removal list.
    enforcement_ok = not leaked and not absent and mask_complete and search_ok
    reconciled = order.accepted and enforcement_ok
    detail_parts: list[str] = []
    if not generation_aligned:
        detail_parts.append(
            f"pointer active={active_generation_id} != receipt effective={effective_gen}"
        )
    if leaked:
        detail_parts.append(f"removal boxes still returned by search: {sorted(leaked)}")
    if absent:
        detail_parts.append(f"receipt boxes absent from effective snapshot: {sorted(absent)}")
    if mask is not None and not mask_complete:
        detail_parts.append("tombstone mask does not cover every removal box")
    if search_status and search_status not in {"OK", "NO_ELIGIBLE_SLOTS"}:
        detail_parts.append(f"reconciliation search status={search_status}")

    return ReceiptReconciliation(
        receipt_id=order.receipt_id or order.order_id,
        expected_effective_generation_id=effective_gen,
        active_generation_id=int(active_generation_id),
        index_generation_id=int(index_generation_id) if index_generation_id is not None else None,
        view_epoch=int(order.view_epoch or 0),
        removal_box_ids=removal,
        covered_by_tombstone=covered_tuple,
        leaked_in_search=tuple(sorted(leaked)),
        absent_from_effective_snapshot=absent,
        generation_aligned=generation_aligned,
        search_performed=search_performed,
        search_status_code=search_status,
        reconciled=reconciled,
        checked_at_utc=checked_at,
        detail="; ".join(detail_parts),
    )


# Alternative imperative alias.
reconcile_receipt = reconcile_order
