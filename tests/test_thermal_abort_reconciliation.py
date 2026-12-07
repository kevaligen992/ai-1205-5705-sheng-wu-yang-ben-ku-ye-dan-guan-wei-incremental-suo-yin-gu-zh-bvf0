"""Regression tests for the completed thermal-abort 撤位入口.

Covers the acceptance contract from the task:

1. Receipt removal list + effective generation reconcile with slot-selection results.
2. Rollback reuses the old generation number; repeated reuse gets a distinct view epoch.
3. Old version with healthy + faulty boxes: the system isolates only the fault cascade.
4. Durable isolation survives service restart and a new healthy-dewar generation.
5. Lost-receipt retry returns the original receipt and books no duplicate ledger entry.
6. Rollback targeting an already-aborted generation is refused, selection results preserved.
"""

from __future__ import annotations

import json
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from biobank_cryo_index.aliquot_slot_matcher import AliquotMatchQuery, AliquotSlotMatcherService
from biobank_cryo_index.biobank_index_ledger import BiobankIndexLedgerService
from biobank_cryo_index.biosafety_dual_index import BiosafetyDualIndexService
from biobank_cryo_index.cryo_gen_committer import CommitRequest, CryoGenCommitterService
from biobank_cryo_index.cryo_rack_ingest import ArbitratedRackState
from biobank_cryo_index.dewar_tombstone_map import DewarTombstoneService, ThermalExcursionEvent
from biobank_cryo_index.pipeline import BiobankCryoPipeline
from biobank_cryo_index.server import create_http_server
from biobank_cryo_index.thermal_abort_reverter import (
    RollbackRequest,
    ThermalAbortReverterService,
)


def make_state(
    box_id: str,
    dewar_id: str,
    free_slots: int,
    bsl: int = 2,
    tags: tuple[str, ...] = ("pbmc", "oncology"),
) -> ArbitratedRackState:
    return ArbitratedRackState(
        box_id=box_id,
        dewar_id=dewar_id,
        rack_id=f"RACK-{box_id}",
        zone="LN2_VAPOR",
        biosafety_level=bsl,
        box_format="9x9",
        capacity=81,
        free_slots=free_slots,
        occupied_slots=81 - free_slots,
        reserved_slots=0,
        quarantined_slots=0,
        temp_celsius=-190.5,
        is_quarantined=False,
        status_code="READY",
        specimen_tags=tags,
        thermal_signature=(0.95, 0.08, 0.91, 0.94),
        winning_event_id=f"EV-{box_id}",
        winning_rule_id="R_SYNC",
        updated_at_utc="2026-12-05T10:00:00Z",
    )


CRITICAL_EXC = ThermalExcursionEvent(
    "EXC-LN2-BREACH-01",
    "DEWAR-LN2-02",
    None,
    "LN2_VAPOR",
    -146.2,
    -150.0,
    "2026-12-05T12:02:00Z",
)


class _ManualStack:
    """Full wired stack using a temp SQLite DB and the in-memory receipt registry."""

    def __init__(self, tmp_dir: Path) -> None:
        self.db_path = tmp_dir / "cryo.sqlite3"
        self.snap_dir = tmp_dir / "snapshots"
        self.dual = BiosafetyDualIndexService()
        self.tomb = DewarTombstoneService()
        self.matcher = AliquotSlotMatcherService(self.dual, self.tomb)
        self.ledger = BiobankIndexLedgerService(self.db_path)
        self.committer = CryoGenCommitterService(
            db_path=self.db_path,
            snapshot_dir=self.snap_dir,
            dual_index=self.dual,
            tombstones=self.tomb,
            matcher=self.matcher,
            ledger=self.ledger,
        )
        self.reverter = ThermalAbortReverterService(self.committer)

        self.gen1 = (
            make_state("BOX-1", "DEWAR-LN2-01", 40, bsl=2),
            make_state("BOX-2", "DEWAR-LN2-02", 50, bsl=3),
        )
        self.gen2 = (
            make_state("BOX-1", "DEWAR-LN2-01", 20, bsl=2),
            make_state("BOX-2", "DEWAR-LN2-02", 48, bsl=3),
        )
        self.committer.commit_generation(
            CommitRequest(0, self.gen1, config_params={"v": 1}, commit_ts_utc="2026-12-05T10:30:00Z")
        )
        self.committer.commit_generation(
            CommitRequest(1, self.gen2, config_params={"v": 1}, commit_ts_utc="2026-12-05T12:00:00Z")
        )

    def abort_request(self, **overrides: object) -> RollbackRequest:
        params: dict[str, object] = dict(
            expected_active_generation=2,
            target_generation_id=1,
            trigger_excursions=(CRITICAL_EXC,),
            reason="ln2_dewar_02_breached_minus_150c",
            operator_id="cryo_safety_daemon",
            abort_ts_utc="2026-12-05T12:05:00Z",
        )
        params.update(overrides)
        return RollbackRequest(**params)  # type: ignore[arg-type]

    def search(self, bsl: int, tags: tuple[str, ...] = (), top_k: int = 5) -> object:
        return self.matcher.match_slots(
            AliquotMatchQuery(
                f"Q-{bsl}-{'-'.join(tags) or 'all'}",
                "LN2_VAPOR",
                bsl,
                tags=tags,
                top_k=top_k,
            )
        )


class TestReceiptReconciliation(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.stack = _ManualStack(Path(self.tmp.name))

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_receipt_list_and_effective_generation_reconcile_with_index(self) -> None:
        # Pre-abort selection at gen 2 serves the updated healthy box free count.
        pre = self.stack.search(2, tags=("pbmc",))
        self.assertEqual(pre.generation_id, 2)
        self.assertEqual(pre.candidates[0].box_id, "BOX-1")
        self.assertEqual(pre.candidates[0].free_slots, 20)

        order = self.stack.reverter.revert_on_abort(self.stack.abort_request())
        self.assertTrue(order.accepted, order.error_detail)

        # Receipt identity and reused old effective generation.
        self.assertEqual(order.status_code, "ROLLBACK_COMPLETED")
        self.assertEqual(order.order_id, order.receipt_id)
        self.assertEqual(order.from_generation_id, 2)
        self.assertEqual(order.to_generation_id, 1)
        self.assertEqual(order.effective_generation_id, 1)
        self.assertEqual(order.view_epoch, 1)
        # The authoritative removal list is the faulty-dewar cascade on the OLD view;
        # the healthy dewar box is NOT in the list.
        self.assertEqual(order.removal_box_ids, ("BOX-2",))
        self.assertEqual(order.evacuated_box_ids, ("BOX-2",))
        self.assertEqual(order.tombstoned_dewars, ("DEWAR-LN2-02",))
        self.assertIn("BOX-1", order.metadata["retained_healthy_box_ids"])
        self.assertNotIn("BOX-2", order.metadata["retained_healthy_box_ids"])

        # Embedded对账 report proves receipt == index reality.
        report = order.reconciliation
        self.assertTrue(report["reconciled"], report)
        self.assertTrue(report["generation_aligned"])
        self.assertEqual(report["expected_effective_generation_id"], 1)
        self.assertEqual(report["active_generation_id"], 1)
        self.assertEqual(report["index_generation_id"], 1)
        self.assertEqual(report["removal_box_ids"], ["BOX-2"])
        self.assertEqual(report["covered_by_tombstone"], ["BOX-2"])
        self.assertEqual(report["leaked_in_search"], [])
        self.assertTrue(report["search_performed"])

        # Live reconciliation endpoint-equivalent method agrees.
        live = self.stack.reverter.reconcile_order(order.receipt_id)
        self.assertTrue(live.reconciled, live.detail)
        self.assertEqual(live.leaked_in_search, ())

        # Post-rollback selection index is at the reused gen number 1 and the faulty box
        # never appears in any BSL lane; the healthy box keeps serving its old capacity.
        post_bsl2 = self.stack.search(2, tags=("pbmc",))
        self.assertEqual(post_bsl2.generation_id, 1)
        self.assertEqual([c.box_id for c in post_bsl2.candidates], ["BOX-1"])
        self.assertEqual(post_bsl2.candidates[0].free_slots, 40)
        self.assertEqual(post_bsl2.abort_receipt_id, order.receipt_id)
        self.assertEqual(post_bsl2.abort_view_epoch, 1)

        post_bsl3 = self.stack.search(3)
        self.assertEqual(post_bsl3.generation_id, 1)
        self.assertEqual(post_bsl3.status_code, "NO_ELIGIBLE_SLOTS")
        self.assertEqual([c.box_id for c in post_bsl3.candidates], [])
        self.assertEqual(post_bsl3.masked_filtered_count, 1)
        self.assertEqual(post_bsl3.abort_receipt_id, order.receipt_id)

        # Direct tombstone contract check used by the matcher filter.
        self.assertTrue(self.stack.tomb.is_masked("BOX-2", "DEWAR-LN2-02", "RACK-BOX-2"))
        self.assertFalse(self.stack.tomb.is_masked("BOX-1", "DEWAR-LN2-01", "RACK-BOX-1"))

    def test_retry_returns_original_receipt_without_duplicate_ledger(self) -> None:
        req = self.stack.abort_request()
        first = self.stack.reverter.revert_on_abort(req)
        self.assertTrue(first.accepted)
        ledger_rollbacks = [e for e in self.stack.ledger.list_entries() if e.event_type == "ROLLBACK"]
        self.assertEqual(len(ledger_rollbacks), 1)
        original_entry_id = first.ledger_entry_id
        self.assertTrue(original_entry_id)

        # Lost receipt -> identical retry of the same request object.
        retry = self.stack.reverter.revert_on_abort(req)
        self.assertTrue(retry.accepted)
        self.assertTrue(retry.idempotent_replay)
        self.assertEqual(retry.order_id, first.order_id)
        self.assertEqual(retry.receipt_id, first.receipt_id)
        self.assertEqual(retry.ledger_entry_id, original_entry_id)
        self.assertEqual(retry.to_dict()["idempotent_replay"], True)

        # No second pointer move and no second ledger booking.
        self.assertEqual(self.stack.committer.get_active_generation_id(), 1)
        ledger_rollbacks_after = [
            e for e in self.stack.ledger.list_entries() if e.event_type == "ROLLBACK"
        ]
        self.assertEqual(len(ledger_rollbacks_after), 1)
        self.assertEqual(ledger_rollbacks_after[0].entry_id, original_entry_id)

    def test_explicit_idempotency_key_replays_original_receipt(self) -> None:
        req = self.stack.abort_request(idempotency_key="client-retry-key-002")
        first = self.stack.reverter.revert_on_abort(req)
        self.assertTrue(first.accepted, first.error_detail)
        self.assertEqual(first.idempotency_key, "client-retry-key-002")

        retry = self.stack.reverter.revert_on_abort(
            self.stack.abort_request(idempotency_key="client-retry-key-002")
        )
        self.assertTrue(retry.accepted)
        self.assertTrue(retry.idempotent_replay)
        self.assertEqual(retry.receipt_id, first.receipt_id)
        self.assertEqual(
            len([e for e in self.stack.ledger.list_entries() if e.event_type == "ROLLBACK"]),
            1,
        )

        # An unknown key against the now-advanced pointer is a live stale reject, proving
        # idempotency is scoped by key rather than blindly replaying the latest receipt.
        foreign = self.stack.reverter.revert_on_abort(
            self.stack.abort_request(idempotency_key="some-other-key")
        )
        self.assertFalse(foreign.accepted)
        self.assertEqual(foreign.status_code, "STALE_ROLLBACK_REJECTED")

    def test_rollback_to_already_aborted_generation_is_refused_and_view_preserved(self) -> None:
        order = self.stack.reverter.revert_on_abort(self.stack.abort_request())
        self.assertTrue(order.accepted)

        before = self.stack.search(2, tags=("pbmc",))
        before_ids = [c.box_id for c in before.candidates]
        self.assertEqual(before_ids, ["BOX-1"])

        # gen 2 is now REVERTED (the generation the first abort rolled away from).
        records = {g["generation_id"]: g["status"] for g in self.stack.committer.list_snapshots()}
        self.assertEqual(records[2], "REVERTED")
        self.assertEqual(records[1], "ACTIVE")

        bad = self.stack.reverter.revert_on_abort(
            RollbackRequest(expected_active_generation=1, target_generation_id=2)
        )
        self.assertFalse(bad.accepted)
        self.assertEqual(bad.status_code, "TARGET_GENERATION_REVERTED")
        self.assertIn("ALREADY_ABORTED_TARGET", bad.metadata["guard"])

        # Switch refused: pointer, ledger count and selection results are untouched.
        self.assertEqual(self.stack.committer.get_active_generation_id(), 1)
        self.assertEqual(
            len([e for e in self.stack.ledger.list_entries() if e.event_type == "ROLLBACK"]),
            1,
        )
        after = self.stack.search(2, tags=("pbmc",))
        self.assertEqual([c.box_id for c in after.candidates], before_ids)
        self.assertEqual(after.generation_id, 1)
        self.assertEqual(after.candidates[0].free_slots, 40)

    def test_reused_generation_number_gets_distinct_view_epochs(self) -> None:
        first = self.stack.reverter.revert_on_abort(self.stack.abort_request())
        self.assertTrue(first.accepted)
        self.assertEqual((first.effective_generation_id, first.view_epoch), (1, 1))

        # Healthy-dewar new release at gen 3 (full catalog, no re-sent excursion): the
        # durable rule still keeps DEWAR-LN2-02 isolated.
        gen3 = (
            make_state("BOX-1", "DEWAR-LN2-01", 33, bsl=2),
            make_state("BOX-2", "DEWAR-LN2-02", 47, bsl=3),
        )
        gen3_res = self.stack.committer.commit_generation(
            CommitRequest(
                expected_generation=1,
                rack_states=gen3,
                config_params={"v": 1},
                commit_ts_utc="2026-12-05T13:00:00Z",
                reason="healthy_dewar_new_version",
            )
        )
        self.assertTrue(gen3_res.accepted)
        healthy_search = self.stack.search(3)
        self.assertEqual(healthy_search.generation_id, 3)
        self.assertEqual([c.box_id for c in healthy_search.candidates], [])
        self.assertEqual(healthy_search.masked_filtered_count, 1)

        # Second thermal abort rolls gen 3 -> the SAME old gen number 1.
        second_exc = ThermalExcursionEvent(
            "EXC-LN2-BREACH-02",
            "DEWAR-LN2-02",
            None,
            "LN2_VAPOR",
            -148.0,
            -150.0,
            "2026-12-05T13:05:00Z",
        )
        second = self.stack.reverter.revert_on_abort(
            self.stack.abort_request(
                expected_active_generation=3,
                abort_ts_utc="2026-12-05T13:10:00Z",
                trigger_excursions=(second_exc,),
                reason="second_ln202_excursion",
            )
        )
        self.assertTrue(second.accepted, second.error_detail)
        self.assertEqual(second.to_generation_id, 1)  # old number reused
        self.assertEqual(second.effective_generation_id, 1)
        self.assertEqual(second.view_epoch, 2)  # disambiguates the second view of gen 1
        self.assertNotEqual(second.receipt_id, first.receipt_id)
        self.assertTrue(second.reconciliation["reconciled"], second.reconciliation)

        receipts = self.stack.reverter.list_receipts()
        gen1_receipts = [r for r in receipts if r["effective_generation_id"] == 1 and r["accepted"]]
        self.assertEqual(len(gen1_receipts), 2)
        self.assertEqual(sorted(r["view_epoch"] for r in gen1_receipts), [1, 2])

        # The live index now serves the epoch-2 view of gen 1 with the new receipt label.
        live_bsl3 = self.stack.search(3)
        self.assertEqual(live_bsl3.generation_id, 1)
        self.assertEqual(live_bsl3.abort_view_epoch, 2)
        self.assertEqual(live_bsl3.abort_receipt_id, second.receipt_id)
        self.assertEqual([c.box_id for c in live_bsl3.candidates], [])


class TestDurableIsolationAcrossRecovery(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name) / "state"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _seed_and_abort(self, pipe: BiobankCryoPipeline) -> str:
        gen1 = (
            make_state("BOX-1", "DEWAR-LN2-01", 40, bsl=2),
            make_state("BOX-2", "DEWAR-LN2-02", 50, bsl=3),
        )
        gen2 = (
            make_state("BOX-1", "DEWAR-LN2-01", 20, bsl=2),
            make_state("BOX-2", "DEWAR-LN2-02", 48, bsl=3),
        )
        pipe.committer.commit_generation(
            CommitRequest(0, gen1, config_params=pipe.config, commit_ts_utc="2026-12-05T10:30:00Z")
        )
        pipe.committer.commit_generation(
            CommitRequest(1, gen2, config_params=pipe.config, commit_ts_utc="2026-12-05T12:00:00Z")
        )
        order = pipe.rollback_on_excursion(
            expected_active_generation=2,
            target_generation_id=1,
            raw_excursions=[
                {
                    "excursion_id": "EXC-1",
                    "dewar_id": "DEWAR-LN2-02",
                    "rack_id": None,
                    "zone": "LN2_VAPOR",
                    "measured_temp_c": -146.2,
                    "breach_threshold_c": -150.0,
                    "detected_at_utc": "2026-12-05T12:02:00Z",
                }
            ],
            abort_ts_utc="2026-12-05T12:05:00Z",
            idempotency_key="durable-abort-key-1",
        )
        self.assertTrue(order.accepted, order.error_detail)
        return order.receipt_id

    def test_fault_dewar_stays_excluded_after_healthy_commit_and_restart(self) -> None:
        pipe = BiobankCryoPipeline(state_dir=self.state_dir)
        receipt_id = self._seed_and_abort(pipe)

        # Healthy-dewar new version committed without any excursion payload.
        gen3 = (
            make_state("BOX-1", "DEWAR-LN2-01", 37, bsl=2),
            make_state("BOX-2", "DEWAR-LN2-02", 49, bsl=3),
        )
        commit_res = pipe.committer.commit_generation(
            CommitRequest(
                expected_generation=1,
                rack_states=gen3,
                config_params=pipe.config,
                commit_ts_utc="2026-12-05T13:00:00Z",
                reason="healthy_dewar_new_version",
            )
        )
        self.assertTrue(commit_res.accepted)
        after_healthy = pipe.search_slots(
            {"query_id": "Q-H", "required_zone": "LN2_VAPOR", "required_bsl": 3}
        )
        self.assertEqual(after_healthy["generation_id"], 3)
        self.assertEqual([c["box_id"] for c in after_healthy["candidates"]], [])
        self.assertEqual(after_healthy["masked_filtered_count"], 1)
        self.assertIn("DEWAR-LN2-02", pipe.tombstones.current_mask().masked_dewars)

        # Service interruption recovery: a brand-new pipeline against the same state dir
        # rebuilds indexes and replays durable isolation rules.
        recovered = BiobankCryoPipeline(state_dir=self.state_dir)
        self.assertEqual(recovered.committer.get_active_generation_id(), 3)
        recovery_info = recovered.recover_active_view()
        self.assertTrue(recovery_info["recovered"])
        self.assertIn("DEWAR-LN2-02", recovery_info["masked_dewars"])
        self.assertEqual(recovery_info["abort_receipt_id"], receipt_id)

        after_restart = recovered.search_slots(
            {"query_id": "Q-R", "required_zone": "LN2_VAPOR", "required_bsl": 3}
        )
        self.assertEqual(after_restart["status_code"], "NO_ELIGIBLE_SLOTS")
        self.assertEqual([c["box_id"] for c in after_restart["candidates"]], [])
        self.assertEqual(after_restart["abort_receipt_id"], receipt_id)

        # Healthy dewar box remains selectable after restart.
        healthy = recovered.search_slots(
            {
                "query_id": "Q-H2",
                "required_zone": "LN2_VAPOR",
                "required_bsl": 2,
                "tags": ["pbmc"],
            }
        )
        self.assertEqual([c["box_id"] for c in healthy["candidates"]], ["BOX-1"])
        self.assertEqual(healthy["candidates"][0]["free_slots"], 37)

        # Retry after restart with the original key returns the persisted original receipt.
        retry = recovered.rollback_on_excursion(
            expected_active_generation=2,
            target_generation_id=1,
            raw_excursions=[
                {
                    "excursion_id": "EXC-1",
                    "dewar_id": "DEWAR-LN2-02",
                    "rack_id": None,
                    "zone": "LN2_VAPOR",
                    "measured_temp_c": -146.2,
                    "breach_threshold_c": -150.0,
                    "detected_at_utc": "2026-12-05T12:02:00Z",
                }
            ],
            abort_ts_utc="2026-12-05T12:05:00Z",
            idempotency_key="durable-abort-key-1",
        )
        self.assertTrue(retry.accepted)
        self.assertTrue(retry.idempotent_replay)
        self.assertEqual(retry.receipt_id, receipt_id)
        rollback_entries = [
            e for e in recovered.ledger.list_entries() if e.event_type == "ROLLBACK"
        ]
        self.assertEqual(len(rollback_entries), 1)

        report = recovered.reconcile_abort_receipt(receipt_id=receipt_id)
        self.assertTrue(report["reconciled"], report)


class TestRevertHttpContract(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name) / "state"
        self.server, self.pipeline = create_http_server(
            host="127.0.0.1", port=0, state_dir=str(self.state_dir)
        )
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        self.tmp.cleanup()

    def _post(self, path: str, payload: dict) -> tuple[int, dict]:
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def _get(self, path: str) -> tuple[int, dict]:
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=8) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def test_http_receipt_retry_reconcile_and_aborted_target_guard(self) -> None:
        sample_exc = json.loads(
            (PROJECT_ROOT / "sample_data" / "thermal_excursions_and_windows.json").read_text(
                encoding="utf-8"
            )
        )["critical_excursions"]

        status, degraded = self._post("/api/v1/biobank/degraded", {})
        self.assertEqual(status, 200)
        self.assertTrue(degraded["rollback_order"]["accepted"])
        self.assertEqual(degraded["active_generation_after_rollback"], 1)

        status, receipts_doc = self._get("/api/v1/biobank/abort-receipts")
        self.assertEqual(status, 200)
        receipts = receipts_doc["receipts"]
        self.assertTrue(receipts)
        receipt = receipts[-1]
        self.assertIn("BOX-LN2-201", receipt["removal_box_ids"])
        receipt_id = receipt["receipt_id"]
        idem_key = receipt["idempotency_key"]
        self.assertTrue(receipts_doc["active_isolation_rules"])

        # Fetch the original receipt document directly.
        status, fetched = self._get(f"/api/v1/biobank/abort-receipts/{receipt_id}")
        self.assertEqual(status, 200)
        self.assertEqual(fetched["receipt_id"], receipt_id)
        self.assertTrue(fetched["accepted"])

        # Retry with the persisted idempotency key -> original receipt, replay marker.
        status, replay = self._post(
            "/api/v1/biobank/revert",
            {"idempotency_key": idem_key, "expected_active_generation": 2, "target_generation_id": 1},
        )
        self.assertEqual(status, 200)
        self.assertTrue(replay["accepted"])
        self.assertTrue(replay["idempotent_replay"])
        self.assertEqual(replay["receipt_id"], receipt_id)
        self.assertEqual(replay["removal_box_ids"], ["BOX-LN2-201"])

        # Retry with the exact original body (no explicit key) -> deterministic replay too.
        original_body = {
            "expected_active_generation": 2,
            "target_generation_id": 1,
            "excursions": sample_exc,
            "reason": "ln2_dewar_02_breached_minus_150c",
            "operator_id": "cryo_safety_daemon",
            "abort_ts_utc": "2026-12-05T12:05:00Z",
        }
        status, replay2 = self._post("/api/v1/biobank/revert", original_body)
        self.assertEqual(status, 200)
        self.assertTrue(replay2["idempotent_replay"])
        self.assertEqual(replay2["receipt_id"], receipt_id)

        status, ledger_doc = self._get("/api/v1/biobank/ledger")
        rollback_entries = [e for e in ledger_doc["entries"] if e["event_type"] == "ROLLBACK"]
        self.assertEqual(len(rollback_entries), 1)

        # Reconciliation endpoint reports the receipt/index agreement.
        status, report = self._post("/api/v1/biobank/reconcile", {"receipt_id": receipt_id})
        self.assertEqual(status, 200)
        self.assertTrue(report["reconciled"], report)
        self.assertTrue(report["generation_aligned"])
        self.assertEqual(report["leaked_in_search"], [])
        self.assertEqual(report["expected_effective_generation_id"], 1)

        # Rolling back to the already-aborted gen 2 is a 409 refusal; pointer preserved.
        status, blocked = self._post(
            "/api/v1/biobank/revert",
            {"expected_active_generation": 1, "target_generation_id": 2, "excursions": []},
        )
        self.assertEqual(status, 409)
        self.assertFalse(blocked["accepted"])
        self.assertEqual(blocked["status_code"], "TARGET_GENERATION_REVERTED")

        status, health = self._get("/healthz")
        self.assertEqual(status, 200)
        self.assertEqual(health["active_generation_id"], 1)

        # Unknown receipt reconciliation is 404, not a 500.
        status, missing = self._post("/api/v1/biobank/reconcile", {"receipt_id": "rb-nope"})
        self.assertEqual(status, 404)
        self.assertIn("error", missing)


if __name__ == "__main__":
    unittest.main()
