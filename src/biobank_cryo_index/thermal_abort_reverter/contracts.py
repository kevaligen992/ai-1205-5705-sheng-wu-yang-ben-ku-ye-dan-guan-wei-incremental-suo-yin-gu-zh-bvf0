"""Data contracts for thermal-excursion assessment and generation abort rollback."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any

from biobank_cryo_index.dewar_tombstone_map.contracts import ThermalExcursionEvent


@dataclass(frozen=True)
class ExcursionAssessment:
    """Risk assessment of thermal telemetry breaches across cryogenic zones."""

    breach_detected: bool
    breaching_excursions: tuple[ThermalExcursionEvent, ...]
    compromised_dewars: tuple[str, ...]
    compromised_racks: tuple[str, ...]
    affected_box_ids: tuple[str, ...]
    severity_summary: str


@dataclass(frozen=True)
class RollbackRequest:
    """Optimistic rollback request triggered by a thermal excursion or fault abort."""

    expected_active_generation: int
    target_generation_id: int | None
    trigger_excursions: tuple[ThermalExcursionEvent, ...] = ()
    reason: str = "thermal_excursion_abort"
    operator_id: str = "cryo_safety_daemon"
    abort_ts_utc: str = "2026-12-05T12:05:00Z"
    # Client-supplied idempotency key for lost-receipt retries. When omitted the entry
    # derives a deterministic key from the canonical request so identical retries still
    # return the original receipt without booking a second ledger entry.
    idempotency_key: str | None = None
    # Optional alias accepted by clients that call their retry token "request_id".
    request_id: str | None = None

    def client_idempotency_key(self) -> str | None:
        return self.idempotency_key or self.request_id

    def canonical_fingerprint(self) -> str:
        """Stable fingerprint over every semantic request field (order-independent)."""
        import hashlib
        import json

        payload = {
            "expected_active_generation": self.expected_active_generation,
            "target_generation_id": self.target_generation_id,
            "reason": self.reason,
            "operator_id": self.operator_id,
            "abort_ts_utc": self.abort_ts_utc,
            "idempotency_key": self.client_idempotency_key(),
            "excursions": [
                {
                    "excursion_id": e.excursion_id,
                    "dewar_id": e.dewar_id,
                    "rack_id": e.rack_id,
                    "zone": e.zone,
                    "measured_temp_c": e.measured_temp_c,
                    "breach_threshold_c": e.breach_threshold_c,
                    "detected_at_utc": e.detected_at_utc,
                    "severity": e.severity,
                }
                for e in self.trigger_excursions
            ],
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, ensure_ascii=True, separators=(",", ":")).encode(
                "utf-8"
            )
        ).hexdigest()[:16]


@dataclass(frozen=True)
class ReceiptReconciliation:
    """Result of对账 (reconciliation) between an abort receipt and the live slot index."""

    receipt_id: str
    expected_effective_generation_id: int
    active_generation_id: int
    index_generation_id: int | None
    view_epoch: int
    removal_box_ids: tuple[str, ...]
    covered_by_tombstone: tuple[str, ...] = ()
    leaked_in_search: tuple[str, ...] = ()
    absent_from_effective_snapshot: tuple[str, ...] = ()
    generation_aligned: bool = False
    search_performed: bool = False
    search_status_code: str = ""
    reconciled: bool = False
    checked_at_utc: str = ""
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "expected_effective_generation_id": self.expected_effective_generation_id,
            "active_generation_id": self.active_generation_id,
            "index_generation_id": self.index_generation_id,
            "view_epoch": self.view_epoch,
            "removal_box_ids": list(self.removal_box_ids),
            "covered_by_tombstone": list(self.covered_by_tombstone),
            "leaked_in_search": list(self.leaked_in_search),
            "absent_from_effective_snapshot": list(self.absent_from_effective_snapshot),
            "generation_aligned": self.generation_aligned,
            "search_performed": self.search_performed,
            "search_status_code": self.search_status_code,
            "reconciled": self.reconciled,
            "checked_at_utc": self.checked_at_utc,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class RollbackOrder:
    """Auditable evacuation and generation-revert order produced on thermal abort."""

    order_id: str
    accepted: bool
    status_code: str
    from_generation_id: int
    to_generation_id: int
    restored_config_hash: str
    evacuated_box_ids: tuple[str, ...]
    tombstoned_dewars: tuple[str, ...]
    propagated_modules: tuple[str, ...]
    ledger_entry_id: str
    error_detail: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)
    # --- 撤位回执对账扩展（向后兼容，均有默认值） ---
    receipt_id: str = ""
    idempotency_key: str = ""
    effective_generation_id: int = 0
    removal_box_ids: tuple[str, ...] = ()
    view_epoch: int = 0
    idempotent_replay: bool = False
    reconciliation: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        # Frozen dataclass: normalize derived identity fields once.
        if not self.receipt_id:
            object.__setattr__(self, "receipt_id", self.order_id)
        if not self.effective_generation_id:
            object.__setattr__(self, "effective_generation_id", self.to_generation_id)
        if not self.removal_box_ids:
            object.__setattr__(self, "removal_box_ids", self.evacuated_box_ids)

    def with_replay_marker(self) -> "RollbackOrder":
        return replace(self, idempotent_replay=True)

    def to_dict(self) -> dict[str, Any]:
        removal = list(self.removal_box_ids or self.evacuated_box_ids)
        return {
            "order_id": self.order_id,
            "receipt_id": self.receipt_id or self.order_id,
            "idempotency_key": self.idempotency_key,
            "accepted": self.accepted,
            "status_code": self.status_code,
            "from_generation_id": self.from_generation_id,
            "to_generation_id": self.to_generation_id,
            "effective_generation_id": self.effective_generation_id or self.to_generation_id,
            "view_epoch": self.view_epoch,
            "restored_config_hash": self.restored_config_hash,
            "evacuated_box_ids": list(self.evacuated_box_ids),
            "removal_box_ids": removal,
            "removed_box_ids": removal,
            "tombstoned_dewars": list(self.tombstoned_dewars),
            "propagated_modules": list(self.propagated_modules),
            "ledger_entry_id": self.ledger_entry_id,
            "error_detail": self.error_detail,
            "idempotent_replay": self.idempotent_replay,
            "reconciliation": self.reconciliation,
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "RollbackOrder":
        evacuated = tuple(str(b) for b in raw.get("evacuated_box_ids", ()))
        removal_raw = raw.get("removal_box_ids") or raw.get("removed_box_ids") or evacuated
        return cls(
            order_id=str(raw["order_id"]),
            accepted=bool(raw["accepted"]),
            status_code=str(raw["status_code"]),
            from_generation_id=int(raw["from_generation_id"]),
            to_generation_id=int(raw["to_generation_id"]),
            restored_config_hash=str(raw.get("restored_config_hash", "")),
            evacuated_box_ids=evacuated,
            tombstoned_dewars=tuple(str(d) for d in raw.get("tombstoned_dewars", ())),
            propagated_modules=tuple(str(m) for m in raw.get("propagated_modules", ())),
            ledger_entry_id=str(raw.get("ledger_entry_id", "")),
            error_detail=str(raw.get("error_detail", "")),
            metadata=dict(raw.get("metadata", {}) or {}),
            receipt_id=str(raw.get("receipt_id", "")),
            idempotency_key=str(raw.get("idempotency_key", "")),
            effective_generation_id=int(raw.get("effective_generation_id", 0) or 0),
            removal_box_ids=tuple(str(b) for b in removal_raw),
            view_epoch=int(raw.get("view_epoch", 0) or 0),
            idempotent_replay=bool(raw.get("idempotent_replay", False)),
            reconciliation=dict(raw.get("reconciliation", {}) or {}),
        )


# Descriptive alias for callers that name the对账 report "ReconciliationReport".
ReconciliationReport = ReceiptReconciliation
