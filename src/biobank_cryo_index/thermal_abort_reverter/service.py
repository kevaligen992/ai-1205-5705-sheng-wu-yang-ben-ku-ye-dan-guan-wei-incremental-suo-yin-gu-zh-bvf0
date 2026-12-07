"""Public facade service for thermal-excursion assessment and generation rollback."""

from __future__ import annotations

from typing import Any, Callable, Iterable

from biobank_cryo_index.aliquot_slot_matcher.contracts import AliquotMatchQuery
from biobank_cryo_index.cryo_gen_committer.service import CryoGenCommitterService
from biobank_cryo_index.cryo_rack_ingest.contracts import ArbitratedRackState
from biobank_cryo_index.dewar_tombstone_map.contracts import ThermalExcursionEvent

from .abort_rollback import execute_thermal_abort
from .contracts import (
    ExcursionAssessment,
    ReceiptReconciliation,
    RollbackOrder,
    RollbackRequest,
)
from .reconciliation import reconcile_order as run_reconciliation
from .receipt_store import AbortReceiptStore, InMemoryAbortReceiptRegistry


class ThermalAbortReverterService:
    """Assesses thermal excursions and reverts generation pointers atomically."""

    def __init__(
        self,
        committer: CryoGenCommitterService,
        receipt_store: AbortReceiptStore | InMemoryAbortReceiptRegistry | None = None,
        tombstones: Any | None = None,
        search_runner: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    ) -> None:
        self._committer = committer
        if receipt_store is not None:
            self._receipt_store = receipt_store
        else:
            # Default to the committer's own WAL database so retries and durable isolation
            # survive re-construction of the service (and process recovery). Fall back to
            # an in-process registry only when no database path is available.
            db_path = getattr(committer, "db_path", None)
            self._receipt_store = (
                AbortReceiptStore(db_path) if db_path is not None else InMemoryAbortReceiptRegistry()
            )
        self._search_runner = search_runner
        resolved_tombstones = tombstones
        if resolved_tombstones is None:
            resolved_tombstones = getattr(committer, "tombstones", None)
        # Lightweight unit wiring constructs the tombstone service without a durable
        # provider; attach this reverter's registry so rules from earlier receipts keep
        # being merged into later generation propagations within the process.
        if (
            resolved_tombstones is not None
            and getattr(resolved_tombstones, "_isolation_provider", None) is None
            and hasattr(resolved_tombstones, "attach_isolation_provider")
        ):
            resolved_tombstones.attach_isolation_provider(
                self._receipt_store.active_isolation_rules
            )
        self._tombstones = resolved_tombstones

    @property
    def receipt_store(self) -> Any:
        return self._receipt_store

    def assess_excursions(
        self,
        excursions: Iterable[ThermalExcursionEvent],
        rack_states: Iterable[ArbitratedRackState],
    ) -> ExcursionAssessment:
        from .abort_rollback import assess_thermal_excursions

        return assess_thermal_excursions(excursions, rack_states)

    def revert_on_abort(self, request: RollbackRequest) -> RollbackOrder:
        return execute_thermal_abort(
            request,
            self._committer,
            receipt_store=self._receipt_store,
            tombstones=self._tombstones,
            search_runner=self._resolve_search_runner(),
        )

    def _resolve_search_runner(self) -> Callable[[dict[str, Any]], dict[str, Any]] | None:
        if self._search_runner is not None:
            return self._search_runner
        matcher = getattr(self._committer, "matcher", None)
        if matcher is None:
            return None

        def _runner(query_dict: dict[str, Any]) -> dict[str, Any]:
            query = AliquotMatchQuery(
                query_id=str(query_dict.get("query_id", "Q-RECON")),
                required_zone=str(query_dict["required_zone"]),
                required_bsl=int(query_dict["required_bsl"]),
                min_free_slots=int(query_dict.get("min_free_slots", 0)),
                temp_low_c=query_dict.get("temp_low_c"),
                temp_high_c=query_dict.get("temp_high_c"),
                tags=tuple(str(t) for t in query_dict.get("tags", ())),
                query_thermal_vec=tuple(
                    float(x) for x in query_dict.get("query_thermal_vec", (0.9, 0.1, 0.85, 0.9))
                ),
                top_k=int(query_dict.get("top_k", 10)),
                strict_bsl_isolation=bool(query_dict.get("strict_bsl_isolation", True)),
                expected_generation_id=query_dict.get("expected_generation_id"),
                expected_config_hash=query_dict.get("expected_config_hash"),
                historical_positions={
                    str(k): int(v) for k, v in query_dict.get("historical_positions", {}).items()
                },
            )
            return matcher.match_slots(query).to_dict()

        return _runner

    def _resolve_tombstones(self) -> Any | None:
        if self._tombstones is not None:
            return self._tombstones
        return getattr(self._committer, "tombstones", None)

    def reconcile_order(
        self,
        receipt: RollbackOrder | str | dict[str, Any],
        *,
        checked_at_utc: str = "",
    ) -> ReceiptReconciliation:
        """Reconcile a receipt object, receipt id, idempotency key, or serialized order."""
        order = self._coerce_order(receipt)
        effective_gen = order.effective_generation_id or order.to_generation_id
        snapshot = self._committer.get_snapshot(effective_gen)
        tombstones = self._resolve_tombstones()
        mask = tombstones.current_mask() if tombstones is not None else None
        return run_reconciliation(
            order,
            active_generation_id=self._committer.get_active_generation_id(),
            effective_snapshot=snapshot,
            mask=mask,
            search_runner=self._resolve_search_runner(),
            checked_at_utc=checked_at_utc,
        )

    #: Descriptive aliases for callers that think in terms of index reconciliation.
    reconcile_with_index = reconcile_order
    reconcile = reconcile_order

    def _coerce_order(self, receipt: RollbackOrder | str | dict[str, Any]) -> RollbackOrder:
        if isinstance(receipt, RollbackOrder):
            return receipt
        if isinstance(receipt, dict):
            return RollbackOrder.from_dict(receipt)
        if isinstance(receipt, str):
            record = self._receipt_store.find_by_receipt_id(receipt)
            if record is None:
                record = self._receipt_store.find_completed(receipt)
            if record is None:
                raise KeyError(f"Unknown abort receipt: {receipt}")
            return RollbackOrder.from_dict(record["order"])
        raise TypeError(f"Unsupported receipt reference type: {type(receipt)!r}")

    def get_receipt(self, receipt_id: str) -> dict[str, Any] | None:
        record = self._receipt_store.find_by_receipt_id(receipt_id)
        if record is None:
            record = self._receipt_store.find_completed(receipt_id)
        return record

    def list_receipts(self) -> list[dict[str, Any]]:
        return self._receipt_store.list_receipts()

    def active_isolation_rules(self) -> tuple[Any, ...]:
        return self._receipt_store.active_isolation_rules()
