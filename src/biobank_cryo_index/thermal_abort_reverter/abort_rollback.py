"""Thermal breach assessment and optimistic generation rollback execution.

The entry point implemented here is the thermal-abort 撤位入口. Its contracts are:

* The receipt's removal list and effective generation are compiled against the
  *restored (old)* generation view that the selection index will actually serve, and the
  receipt carries a reconciliation report proving the list is isolated in the index.
* The rollback deliberately keeps reusing the old generation number; a monotonic
  ``view_epoch`` plus the receipt id disambiguates the two selection views that the same
  generation number can denote.
* Durable isolation rules are persisted with the receipt so the faulted dewar stays out
  of selection after service restart or after a new release for a healthy dewar.
* Retrying a lost receipt with the same idempotency key returns the original receipt and
  never moves the pointer or books a second ledger entry.
* Rolling back to a generation that was itself already thermal-aborted (``REVERTED`` or a
  prior abort source) is refused and the current selection view is preserved.
"""

from __future__ import annotations

import hashlib
from dataclasses import replace
from typing import Any, Callable, Iterable

from biobank_cryo_index.cryo_gen_committer.service import CryoGenCommitterService
from biobank_cryo_index.cryo_rack_ingest.contracts import ZONE_SPECS, ArbitratedRackState
from biobank_cryo_index.dewar_tombstone_map.contracts import IsolationRule, ThermalExcursionEvent

from .contracts import ExcursionAssessment, RollbackOrder, RollbackRequest
from .reconciliation import reconcile_order as run_reconciliation
from .receipt_store import InMemoryAbortReceiptRegistry

#: Target generation is already in a thermal-aborted (REVERTED) lifecycle state.
STATUS_TARGET_GENERATION_REVERTED = "TARGET_GENERATION_REVERTED"
#: The effective snapshot referenced by the target generation cannot be loaded.
STATUS_TARGET_SNAPSHOT_MISSING = "TARGET_SNAPSHOT_MISSING"
STATUS_ROLLBACK_COMPLETED = "ROLLBACK_COMPLETED"


def assess_thermal_excursions(
    excursions: Iterable[ThermalExcursionEvent],
    rack_states: Iterable[ArbitratedRackState],
) -> ExcursionAssessment:
    """Identify breaching thermal excursions and cascade to affected dewars/racks/boxes."""
    breaches: list[ThermalExcursionEvent] = []
    dewars: set[str] = set()
    racks: set[str] = set()

    for exc in excursions:
        spec = ZONE_SPECS.get(exc.zone)
        zone_limit = spec.excursion_breach_c if spec else exc.breach_threshold_c
        effective_limit = min(zone_limit, exc.breach_threshold_c)
        if exc.measured_temp_c >= effective_limit:
            breaches.append(exc)
            if exc.rack_id:
                racks.add(exc.rack_id)
            else:
                dewars.add(exc.dewar_id)

    affected_boxes = sorted(
        st.box_id
        for st in rack_states
        if st.dewar_id in dewars or st.rack_id in racks or st.is_quarantined
    )
    severity = "CRITICAL_BREACH" if breaches else "NOMINAL"
    return ExcursionAssessment(
        breach_detected=bool(breaches),
        breaching_excursions=tuple(breaches),
        compromised_dewars=tuple(sorted(dewars)),
        compromised_racks=tuple(sorted(racks)),
        affected_box_ids=tuple(affected_boxes),
        severity_summary=severity,
    )


def derive_order_id(request: RollbackRequest) -> str:
    """Deterministic receipt/order id from the rollback lock and abort timestamp."""
    order_seed = f"{request.expected_active_generation}:{request.target_generation_id}:{request.abort_ts_utc}"
    return "rb-" + hashlib.sha256(order_seed.encode("utf-8")).hexdigest()[:12]


def derive_idempotency_key(request: RollbackRequest, order_id: str) -> str:
    """Client key wins; otherwise derive a stable retry key from the whole request."""
    client_key = request.client_idempotency_key()
    if client_key:
        return str(client_key)
    return f"abort-idem-{order_id}-{request.canonical_fingerprint()}"


def _reject_order(
    *,
    order_id: str,
    idempotency_key: str,
    request: RollbackRequest,
    active_gen: int,
    target_gen: int | None,
    status_code: str,
    error_detail: str,
    evacuated_box_ids: tuple[str, ...] = (),
    tombstoned_dewars: tuple[str, ...] = (),
    metadata: dict[str, Any] | None = None,
) -> RollbackOrder:
    meta = {"idempotency_key": idempotency_key}
    if metadata:
        meta.update(metadata)
    return RollbackOrder(
        order_id=order_id,
        accepted=False,
        status_code=status_code,
        from_generation_id=active_gen,
        to_generation_id=target_gen if target_gen is not None else 0,
        restored_config_hash="",
        evacuated_box_ids=evacuated_box_ids,
        tombstoned_dewars=tombstoned_dewars,
        propagated_modules=(),
        ledger_entry_id="",
        error_detail=error_detail,
        idempotency_key=idempotency_key,
        metadata=meta,
    )


def _find_generation_record(committer: CryoGenCommitterService, generation_id: int) -> dict[str, Any] | None:
    for record in committer.list_snapshots():
        try:
            if int(record.get("generation_id", -1)) == generation_id:
                return record
        except (TypeError, ValueError):
            continue
    return None


def _build_isolation_rules(
    *,
    order_id: str,
    assessment: ExcursionAssessment,
    view_epoch: int,
    abort_ts_utc: str,
    target_generation_id: int,
) -> tuple[IsolationRule, ...]:
    """Turn the system's cascade decision into durable dewar/rack isolation rules."""
    excursion_by_target: dict[str, str] = {}
    for exc in assessment.breaching_excursions:
        target = exc.rack_id if exc.rack_id else exc.dewar_id
        if target:
            excursion_by_target.setdefault(target, exc.excursion_id)

    rules: list[IsolationRule] = []
    for dewar_id in assessment.compromised_dewars:
        rules.append(
            IsolationRule(
                rule_id=f"iso-{order_id}-dewar-{dewar_id}",
                source_receipt_id=order_id,
                target_kind="DEWAR",
                target_id=dewar_id,
                excursion_id=excursion_by_target.get(dewar_id, ""),
                reason=f"thermal breach isolation for rollback to generation {target_generation_id}",
                view_epoch=view_epoch,
                created_at_utc=abort_ts_utc,
            )
        )
    for rack_id in assessment.compromised_racks:
        rules.append(
            IsolationRule(
                rule_id=f"iso-{order_id}-rack-{rack_id}",
                source_receipt_id=order_id,
                target_kind="RACK",
                target_id=rack_id,
                excursion_id=excursion_by_target.get(rack_id, ""),
                reason=f"thermal breach rack isolation for rollback to generation {target_generation_id}",
                view_epoch=view_epoch,
                created_at_utc=abort_ts_utc,
            )
        )
    return tuple(rules)


def _retained_healthy_box_ids(
    target_states: Iterable[ArbitratedRackState],
    assessment: ExcursionAssessment,
) -> list[str]:
    blocked_dewars = set(assessment.compromised_dewars)
    blocked_racks = set(assessment.compromised_racks)
    removed = set(assessment.affected_box_ids)
    return sorted(
        st.box_id
        for st in target_states
        if not st.is_quarantined
        and st.dewar_id not in blocked_dewars
        and st.rack_id not in blocked_racks
        and st.box_id not in removed
    )


def execute_thermal_abort(
    request: RollbackRequest,
    committer: CryoGenCommitterService,
    *,
    receipt_store: Any | None = None,
    tombstones: Any | None = None,
    search_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
) -> RollbackOrder:
    """Validate rollback generation lock, revert active pointer, and emit RollbackOrder."""
    registry = receipt_store or InMemoryAbortReceiptRegistry()
    order_id = derive_order_id(request)
    idempotency_key = derive_idempotency_key(request, order_id)

    # 0) Lost-receipt retry: same idempotency key -> hand back the original receipt.
    #    This must precede the optimistic generation check because the pointer has
    #    already moved after the first successful (but undelivered) abort.
    stored = registry.find_completed(idempotency_key)
    if stored is not None:
        original = RollbackOrder.from_dict(stored["order"])
        replayed = original.with_replay_marker()
        try:
            registry.record_replay(original.receipt_id or original.order_id)
        except Exception:
            # Replay bookkeeping must never prevent returning the original receipt.
            pass
        return replayed

    active_gen = committer.get_active_generation_id()
    if active_gen != request.expected_active_generation:
        return _reject_order(
            order_id=order_id,
            idempotency_key=idempotency_key,
            request=request,
            active_gen=active_gen,
            target_gen=request.target_generation_id,
            status_code="STALE_ROLLBACK_REJECTED",
            error_detail=(
                f"Expected active generation {request.expected_active_generation}, "
                f"but active generation is {active_gen}"
            ),
        )

    active_snap = committer.get_snapshot(active_gen)
    if active_snap is None:
        return _reject_order(
            order_id=order_id,
            idempotency_key=idempotency_key,
            request=request,
            active_gen=active_gen,
            target_gen=request.target_generation_id or 0,
            status_code="ACTIVE_SNAPSHOT_MISSING",
            error_detail=f"Active generation {active_gen} snapshot could not be loaded",
        )

    target_gen = request.target_generation_id
    if target_gen is None:
        target_gen = active_snap.parent_generation_id
    if target_gen < 1 or target_gen == active_gen:
        return _reject_order(
            order_id=order_id,
            idempotency_key=idempotency_key,
            request=request,
            active_gen=active_gen,
            target_gen=target_gen,
            status_code="NO_CLEAN_ANCESTOR_GENERATION",
            error_detail=f"Cannot revert from generation {active_gen} to {target_gen}",
        )

    # 1) Refuse to switch back to a generation that was itself already evacuated. The
    #    current pointer, index segment, mask and cached selection results stay untouched.
    target_record = _find_generation_record(committer, target_gen)
    target_status = str(target_record.get("status", "")) if target_record is not None else ""
    already_aborted = target_status == "REVERTED" or registry.was_aborted_source(target_gen)
    if already_aborted:
        return _reject_order(
            order_id=order_id,
            idempotency_key=idempotency_key,
            request=request,
            active_gen=active_gen,
            target_gen=target_gen,
            status_code=STATUS_TARGET_GENERATION_REVERTED,
            error_detail=(
                f"Target generation {target_gen} has already been thermal-aborted "
                f"(lifecycle status={target_status or 'ABORTED_SOURCE'}); rollback switch "
                "refused and the current selection view is preserved"
            ),
            metadata={
                "target_generation_status": target_status or "ABORTED_SOURCE",
                "guard": "ALREADY_ABORTED_TARGET_GENERATION",
            },
        )

    target_snap = committer.get_snapshot(target_gen)
    if target_snap is None:
        return _reject_order(
            order_id=order_id,
            idempotency_key=idempotency_key,
            request=request,
            active_gen=active_gen,
            target_gen=target_gen,
            status_code=STATUS_TARGET_SNAPSHOT_MISSING,
            error_detail=f"Target generation {target_gen} snapshot could not be loaded",
        )

    # 2) Compile the authoritative removal list on the EFFECTIVE old-generation view that
    #    the index will serve after the pointer switch. Healthy boxes in the same old
    #    version stay selectable; the system decides the dewar/rack->box cascade.
    assessment = assess_thermal_excursions(request.trigger_excursions, target_snap.rack_states)
    view_epoch = registry.allocate_view_epoch(target_gen)
    rules = _build_isolation_rules(
        order_id=order_id,
        assessment=assessment,
        view_epoch=view_epoch,
        abort_ts_utc=request.abort_ts_utc,
        target_generation_id=target_gen,
    )

    restore_res = committer.restore_generation_pointer(
        expected_active_generation=request.expected_active_generation,
        target_generation_id=target_gen,
        revert_ts_utc=request.abort_ts_utc,
        reason=request.reason,
        operator_id=request.operator_id,
        extra_excursions=assessment.breaching_excursions,
        extra_isolations=rules,
    )

    if not restore_res.accepted or restore_res.snapshot is None:
        return _reject_order(
            order_id=order_id,
            idempotency_key=idempotency_key,
            request=request,
            active_gen=active_gen,
            target_gen=target_gen,
            status_code=restore_res.status_code,
            error_detail=restore_res.error_detail,
            evacuated_box_ids=assessment.affected_box_ids,
            tombstoned_dewars=assessment.compromised_dewars,
        )

    prop = restore_res.propagation
    order = RollbackOrder(
        order_id=order_id,
        receipt_id=order_id,
        idempotency_key=idempotency_key,
        accepted=True,
        status_code=STATUS_ROLLBACK_COMPLETED,
        from_generation_id=active_gen,
        to_generation_id=target_gen,
        effective_generation_id=target_gen,
        view_epoch=view_epoch,
        restored_config_hash=restore_res.snapshot.config_hash,
        evacuated_box_ids=assessment.affected_box_ids,
        removal_box_ids=assessment.affected_box_ids,
        tombstoned_dewars=assessment.compromised_dewars,
        propagated_modules=prop.propagated_modules if prop else (),
        ledger_entry_id=prop.ledger_entry_id if prop else "",
        metadata={
            "breach_detected": assessment.breach_detected,
            "compromised_racks": list(assessment.compromised_racks),
            "severity_summary": assessment.severity_summary,
            "idempotency_key": idempotency_key,
            "abort_ts_utc": request.abort_ts_utc,
            "isolation_decision": "CASCADE_DEWAR_RACK_TO_EFFECTIVE_VIEW",
            "view_discriminator": {
                "generation_id": target_gen,
                "view_epoch": view_epoch,
                "receipt_id": order_id,
            },
            "retained_healthy_box_ids": _retained_healthy_box_ids(
                target_snap.rack_states, assessment
            ),
        },
    )

    # 3) Reconcile receipt list + effective generation against the live selection index.
    mask = None
    if tombstones is not None:
        mask = tombstones.current_mask()
    elif getattr(committer, "tombstones", None) is not None:
        mask = committer.tombstones.current_mask()
    report = run_reconciliation(
        order,
        active_generation_id=committer.get_active_generation_id(),
        effective_snapshot=target_snap,
        mask=mask,
        search_runner=search_runner,
        checked_at_utc=request.abort_ts_utc,
    )
    order = replace(order, reconciliation=report.to_dict())

    # 4) Persist the original receipt and durable isolation rules exactly once.
    registry.save_completed(
        order=order,
        request=request,
        rules=rules,
        created_at_utc=request.abort_ts_utc,
    )
    return order
