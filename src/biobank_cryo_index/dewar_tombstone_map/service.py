"""Public facade service for dewar thermal tombstone masking and maintenance windows."""

from __future__ import annotations

from typing import Any, Callable, Iterable

from biobank_cryo_index.cryo_rack_ingest.contracts import ArbitratedRackState

from .contracts import (
    DewarMaintenanceWindow,
    IsolationRule,
    ThermalExcursionEvent,
    TombstoneMask,
)
from .dewar_tombstone import GenerationTombstoneCache


class DewarTombstoneService:
    """Compiles and serves generation-bound tombstone masks across dewars, racks, and boxes."""

    def __init__(
        self,
        zone_breach_overrides: dict[str, float] | None = None,
        isolation_provider: Callable[[], Iterable[IsolationRule]] | None = None,
    ) -> None:
        self._zone_breach_overrides = zone_breach_overrides
        self._isolation_provider = isolation_provider
        self._cache = GenerationTombstoneCache()

    def active_isolation_rules(self) -> tuple[IsolationRule, ...]:
        """Return durable abort isolation rules currently merged into masks."""
        if self._isolation_provider is None:
            return ()
        return tuple(self._isolation_provider())

    def attach_isolation_provider(
        self, isolation_provider: Callable[[], Iterable[IsolationRule]]
    ) -> None:
        """Attach (or replace) the durable isolation rule provider after construction."""
        self._isolation_provider = isolation_provider

    def on_generation_updated(
        self,
        generation_id: int,
        config_hash: str,
        rack_states: Iterable[ArbitratedRackState],
        excursions: Iterable[ThermalExcursionEvent | dict[str, Any]] = (),
        windows: Iterable[DewarMaintenanceWindow | dict[str, Any]] = (),
        eval_timestamp_utc: str = "2026-12-05T12:00:00Z",
        extra_isolations: Iterable[IsolationRule] = (),
    ) -> TombstoneMask:
        parsed_exc = [
            e if isinstance(e, ThermalExcursionEvent) else ThermalExcursionEvent.from_dict(e)
            for e in excursions
        ]
        parsed_win = [
            w if isinstance(w, DewarMaintenanceWindow) else DewarMaintenanceWindow.from_dict(w)
            for w in windows
        ]
        durable_rules = list(self.active_isolation_rules())
        durable_rules.extend(
            r if isinstance(r, IsolationRule) else IsolationRule.from_dict(r)
            for r in extra_isolations
        )
        return self._cache.refresh(
            excursions=parsed_exc,
            windows=parsed_win,
            rack_states=rack_states,
            eval_timestamp_utc=eval_timestamp_utc,
            generation_id=generation_id,
            config_hash=config_hash,
            zone_breach_overrides=self._zone_breach_overrides,
            durable_isolations=durable_rules,
        )

    def current_mask(self) -> TombstoneMask | None:
        return self._cache.current_mask

    def invalidation_count(self) -> int:
        return self._cache.invalidations

    def is_masked(self, box_id: str, dewar_id: str, rack_id: str) -> bool:
        mask = self._cache.current_mask
        if mask is None:
            return False
        return mask.is_box_masked(box_id, dewar_id, rack_id)
