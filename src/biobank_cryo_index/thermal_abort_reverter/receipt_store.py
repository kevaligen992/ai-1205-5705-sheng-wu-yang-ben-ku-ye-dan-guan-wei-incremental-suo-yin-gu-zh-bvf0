"""Persistent abort-receipt registry and durable isolation rules.

The receipt store is the idempotency backbone of the thermal-abort entry:

* A lost receipt can be retried with the same idempotency key and the system returns the
  original ``RollbackOrder`` without moving the generation pointer or appending another
  ledger entry.
* Isolation rules derived from completed receipts are persisted in SQLite and re-applied
  to every later tombstone compilation, so a faulted dewar stays excluded after a process
  restart or after a new generation is published for a healthy dewar.

An in-memory registry with the same surface is provided for unit wiring that does not
construct a SQLite-backed pipeline.
"""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any, Protocol

from biobank_cryo_index.core.cryo_sqlite import open_wal_db
from biobank_cryo_index.dewar_tombstone_map.contracts import IsolationRule

from .contracts import RollbackOrder, RollbackRequest


class AbortReceiptRegistry(Protocol):
    """Common receipt/isolation registry surface used by the abort orchestrator."""

    def find_completed(self, idempotency_key: str) -> dict[str, Any] | None: ...

    def find_by_receipt_id(self, receipt_id: str) -> dict[str, Any] | None: ...

    def allocate_view_epoch(self, effective_generation_id: int) -> int: ...

    def save_completed(
        self,
        *,
        order: RollbackOrder,
        request: RollbackRequest,
        rules: tuple[IsolationRule, ...],
        created_at_utc: str,
    ) -> None: ...

    def record_replay(self, receipt_id: str) -> None: ...

    def active_isolation_rules(self) -> tuple[IsolationRule, ...]: ...

    def list_receipts(self) -> list[dict[str, Any]]: ...

    def latest_abort_ts(self) -> str | None: ...

    def was_aborted_source(self, generation_id: int) -> bool: ...


class InMemoryAbortReceiptRegistry:
    """Thread-safe in-process receipt registry (default for lightweight unit wiring)."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._by_key: dict[str, dict[str, Any]] = {}
        self._by_id: dict[str, dict[str, Any]] = {}
        self._rules: list[IsolationRule] = []
        self._epoch_by_gen: dict[int, int] = {}

    def find_completed(self, idempotency_key: str) -> dict[str, Any] | None:
        with self._lock:
            return self._by_key.get(idempotency_key)

    def find_by_receipt_id(self, receipt_id: str) -> dict[str, Any] | None:
        with self._lock:
            return self._by_id.get(receipt_id)

    def allocate_view_epoch(self, effective_generation_id: int) -> int:
        with self._lock:
            epoch = self._epoch_by_gen.get(effective_generation_id, 0) + 1
            self._epoch_by_gen[effective_generation_id] = epoch
            return epoch

    def save_completed(
        self,
        *,
        order: RollbackOrder,
        request: RollbackRequest,
        rules: tuple[IsolationRule, ...],
        created_at_utc: str,
    ) -> None:
        record = {
            "receipt_id": order.receipt_id or order.order_id,
            "idempotency_key": order.idempotency_key,
            "request_fingerprint": request.canonical_fingerprint(),
            "accepted": order.accepted,
            "status_code": order.status_code,
            "from_generation_id": order.from_generation_id,
            "effective_generation_id": order.effective_generation_id or order.to_generation_id,
            "view_epoch": order.view_epoch,
            "removal_box_ids": list(order.removal_box_ids or order.evacuated_box_ids),
            "isolation_dewars": list(order.tombstoned_dewars),
            "isolation_racks": list(order.metadata.get("compromised_racks", ())),
            "ledger_entry_id": order.ledger_entry_id,
            "order": order.to_dict(),
            "operator_id": request.operator_id,
            "abort_ts_utc": request.abort_ts_utc,
            "created_at_utc": created_at_utc,
            "replay_count": 0,
        }
        with self._lock:
            self._by_key[order.idempotency_key] = record
            self._by_id[record["receipt_id"]] = record
            existing = {r.rule_id for r in self._rules}
            for rule in rules:
                if rule.rule_id not in existing:
                    self._rules.append(rule)
                    existing.add(rule.rule_id)

    def record_replay(self, receipt_id: str) -> None:
        with self._lock:
            record = self._by_id.get(receipt_id)
            if record is not None:
                record["replay_count"] = int(record.get("replay_count", 0)) + 1
                record["order"]["idempotent_replay"] = True

    def active_isolation_rules(self) -> tuple[IsolationRule, ...]:
        with self._lock:
            return tuple(self._rules)

    def list_receipts(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self._by_id.values()]

    def latest_abort_ts(self) -> str | None:
        with self._lock:
            ts = [r.get("abort_ts_utc", "") for r in self._by_id.values() if r.get("abort_ts_utc")]
            return max(ts) if ts else None

    def was_aborted_source(self, generation_id: int) -> bool:
        with self._lock:
            return any(
                r.get("accepted") and int(r.get("from_generation_id", -1)) == generation_id
                for r in self._by_id.values()
            )


class AbortReceiptStore:
    """SQLite-backed abort receipt and durable isolation rule store."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        conn = open_wal_db(self.db_path)
        conn.close()
        self._lock = threading.RLock()

    def _connect(self):
        return open_wal_db(self.db_path)

    @staticmethod
    def _row_to_record(row: Any) -> dict[str, Any]:
        return {
            "receipt_id": str(row["receipt_id"]),
            "idempotency_key": str(row["idempotency_key"]),
            "request_fingerprint": str(row["request_fingerprint"]),
            "accepted": bool(row["accepted"]),
            "status_code": str(row["status_code"]),
            "from_generation_id": int(row["from_generation_id"]),
            "effective_generation_id": int(row["effective_generation_id"]),
            "view_epoch": int(row["view_epoch"]),
            "removal_box_ids": json.loads(str(row["removal_box_ids_json"])),
            "isolation_dewars": json.loads(str(row["isolation_dewars_json"])),
            "isolation_racks": json.loads(str(row["isolation_racks_json"])),
            "ledger_entry_id": str(row["ledger_entry_id"]),
            "order": json.loads(str(row["order_json"])),
            "operator_id": str(row["operator_id"]),
            "abort_ts_utc": str(row["abort_ts_utc"]),
            "created_at_utc": str(row["created_at_utc"]),
            "replay_count": int(row["replay_count"]),
        }

    def find_completed(self, idempotency_key: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM cryo_abort_receipts WHERE idempotency_key = ? AND accepted = 1",
                (idempotency_key,),
            ).fetchone()
            return self._row_to_record(row) if row is not None else None
        finally:
            conn.close()

    def find_by_receipt_id(self, receipt_id: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM cryo_abort_receipts WHERE receipt_id = ?",
                (receipt_id,),
            ).fetchone()
            return self._row_to_record(row) if row is not None else None
        finally:
            conn.close()

    def allocate_view_epoch(self, effective_generation_id: int) -> int:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                row = conn.execute(
                    """
                    SELECT COALESCE(MAX(view_epoch), 0) + 1 AS next_epoch
                    FROM cryo_abort_receipts
                    WHERE effective_generation_id = ? AND accepted = 1
                    """,
                    (effective_generation_id,),
                ).fetchone()
                conn.execute("COMMIT;")
                return int(row["next_epoch"])
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def save_completed(
        self,
        *,
        order: RollbackOrder,
        request: RollbackRequest,
        rules: tuple[IsolationRule, ...],
        created_at_utc: str,
    ) -> None:
        removal = list(order.removal_box_ids or order.evacuated_box_ids)
        racks = list(order.metadata.get("compromised_racks", ()))
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    """
                    INSERT INTO cryo_abort_receipts (
                        receipt_id, idempotency_key, request_fingerprint, accepted, status_code,
                        from_generation_id, effective_generation_id, view_epoch,
                        removal_box_ids_json, isolation_dewars_json, isolation_racks_json,
                        ledger_entry_id, order_json, operator_id, abort_ts_utc,
                        created_at_utc, replay_count
                    ) VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                    ON CONFLICT(idempotency_key) DO UPDATE SET
                        replay_count = cryo_abort_receipts.replay_count + 1
                    """,
                    (
                        order.receipt_id or order.order_id,
                        order.idempotency_key,
                        request.canonical_fingerprint(),
                        order.status_code,
                        order.from_generation_id,
                        order.effective_generation_id or order.to_generation_id,
                        order.view_epoch,
                        json.dumps(removal, sort_keys=True),
                        json.dumps(list(order.tombstoned_dewars), sort_keys=True),
                        json.dumps(racks, sort_keys=True),
                        order.ledger_entry_id,
                        json.dumps(order.to_dict(), sort_keys=True, ensure_ascii=False),
                        request.operator_id,
                        request.abort_ts_utc,
                        created_at_utc,
                    ),
                )
                for rule in rules:
                    conn.execute(
                        """
                        INSERT INTO cryo_isolation_rules (
                            rule_id, source_receipt_id, target_kind, target_id,
                            excursion_id, reason, view_epoch, active, created_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
                        ON CONFLICT(rule_id) DO NOTHING
                        """,
                        (
                            rule.rule_id,
                            rule.source_receipt_id,
                            rule.target_kind,
                            rule.target_id,
                            rule.excursion_id,
                            rule.reason,
                            rule.view_epoch,
                            rule.created_at_utc or created_at_utc,
                        ),
                    )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
            finally:
                conn.close()

    def record_replay(self, receipt_id: str) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "UPDATE cryo_abort_receipts SET replay_count = replay_count + 1 WHERE receipt_id = ?",
                (receipt_id,),
            )
        finally:
            conn.close()

    def active_isolation_rules(self) -> tuple[IsolationRule, ...]:
        conn = self._connect()
        try:
            rows = conn.execute(
                """
                SELECT rule_id, source_receipt_id, target_kind, target_id, excursion_id,
                       reason, view_epoch, created_at_utc
                FROM cryo_isolation_rules
                WHERE active = 1
                ORDER BY rowid ASC
                """
            ).fetchall()
            return tuple(
                IsolationRule(
                    rule_id=str(r["rule_id"]),
                    source_receipt_id=str(r["source_receipt_id"]),
                    target_kind=str(r["target_kind"]),
                    target_id=str(r["target_id"]),
                    excursion_id=str(r["excursion_id"]),
                    reason=str(r["reason"]),
                    view_epoch=int(r["view_epoch"]),
                    created_at_utc=str(r["created_at_utc"]),
                )
                for r in rows
            )
        finally:
            conn.close()

    def list_receipts(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM cryo_abort_receipts ORDER BY rowid ASC"
            ).fetchall()
            return [self._row_to_record(r) for r in rows]
        finally:
            conn.close()

    def latest_abort_ts(self) -> str | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT MAX(abort_ts_utc) AS ts FROM cryo_abort_receipts WHERE accepted = 1"
            ).fetchone()
            ts = str(row["ts"]) if row is not None and row["ts"] else None
            return ts or None
        finally:
            conn.close()

    def was_aborted_source(self, generation_id: int) -> bool:
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT 1 AS hit FROM cryo_abort_receipts
                WHERE accepted = 1 AND from_generation_id = ? LIMIT 1
                """,
                (generation_id,),
            ).fetchone()
            return row is not None
        finally:
            conn.close()


# Compatibility aliases for alternative naming conventions used by callers/tests.
RollbackReceiptStore = AbortReceiptStore
ThermalAbortReceiptStore = AbortReceiptStore
AbortReceiptLedger = AbortReceiptStore
