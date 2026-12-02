from concurrent.futures import ThreadPoolExecutor

from jointgate.execution import worker
from jointgate.values import Refusal

from support import Case

COMPARE = {"baseline": "baseline", "trial": "trial-alpha", "metric": "weight", "tolerance": 6}
SELF = {"operation": "read-sensors", "mode": "reusable", "opens": ["compare-batch"]}


class Clearances(Case):
    def gated(self, mode="reusable"):
        self.trial.window(selfcheck=SELF | {"mode": mode})
        self.trial.request()
        self.trial.approve()
        self.trial.request("trial-two", operation="compare-batch", purpose="核对合成批次差异")
        self.trial.approve("trial-two")
        return self.trial.ticket(), self.trial.ticket("trial-two")

    def earn(self, capability, call="self-check", who="checker"):
        job = self.trial.reserve(capability, call)
        worker.once(self.gate, who)
        return job

    def test_gated_operation_requires_clearance_from_real_work(self):
        capability, second = self.gated()
        with self.rejected("clearance"):
            self.trial.reserve(second, "gated", COMPARE)
        check = self.trial.reserve(capability, "self-check")
        self.assertEqual(self.call("clearances", {})["items"], [])
        worker.once(self.gate, "checker")
        items = self.call("clearances", {})["items"]
        self.assertEqual(len(items), 1)
        earned = items[0]
        self.assertEqual(earned["job"], check["number"])
        self.assertEqual((earned["mode"], earned["calibration"], earned["valid"]), ("reusable", 1, True))
        gated = self.trial.reserve(second, "gated", COMPARE)
        self.assertEqual(gated["clearance"], earned["code"])
        trace = self.gate.local("trace-job", {"job": check["number"]})
        self.assertEqual(trace["issued_clearance"]["code"], earned["code"])
        trace = self.gate.local("trace-job", {"job": gated["number"]})
        self.assertEqual(trace["clearance"]["code"], earned["code"])
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_single_clearance_spent_exactly_once(self):
        capability, second = self.gated(mode="single")
        self.earn(capability)
        code = self.call("clearances", {})["items"][0]["code"]
        first = self.trial.reserve(second, "gated-one", COMPARE, ref="gated-ref")
        self.assertEqual(first["clearance"], code)
        self.assertEqual(self.trial.reserve(second, "gated-one", COMPARE, ref="gated-ref"), first)
        again = self.trial.reserve(second, "gated-one", COMPARE)
        self.assertEqual((again["number"], again["repeated"]), (first["number"], True))
        with self.rejected("clearance"):
            self.trial.reserve(second, "gated-two", COMPARE)
        detail = self.call("clearance-state", {"clearance": code})
        self.assertEqual(detail["spent_job"], first["number"])
        self.assertEqual([j["number"] for j in detail["opened"]], [first["number"]])
        self.call("cancel-job", {"job": first["number"]})
        with self.rejected("clearance"):
            self.trial.reserve(second, "gated-two", COMPARE)
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_parallel_gated_reserves_spend_single_clearance_once(self):
        capability, second = self.gated(mode="single")
        self.earn(capability)

        def submit(n):
            try:
                return self.trial.reserve(second, f"parallel-{n}", COMPARE)
            except Refusal as error:
                return error.code

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(submit, range(4)))
        self.assertEqual(results.count("clearance"), 3)
        winners = [r for r in results if isinstance(r, dict)]
        self.assertEqual(len(winners), 1)
        code = self.call("clearances", {})["items"][0]["code"]
        detail = self.call("clearance-state", {"clearance": code})
        self.assertEqual(detail["spent_job"], winners[0]["number"])
        self.assertEqual([j["number"] for j in detail["opened"]], [winners[0]["number"]])
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_tampered_clearance_records_are_detected(self):
        capability, second = self.gated(mode="single")
        self.earn(capability)
        code = self.call("clearances", {})["items"][0]["code"]
        gated = self.trial.reserve(second, "gated", COMPARE)
        self.assertTrue(self.gate.local("inspect", {})["ok"])
        with self.trial.database.transaction(write=True) as db:
            db.execute("UPDATE clearances SET spent_job=NULL,spent=NULL WHERE code=?", (code,))
        findings = self.gate.local("inspect", {})["findings"]
        self.assertIn({"group": "clearance", "key": code, "reason": "spent"}, findings)
        self.assertIn({"group": "job", "key": str(gated["number"]), "reason": "clearance_spent"}, findings)
        with self.trial.database.transaction(write=True) as db:
            db.execute("UPDATE clearances SET spent_job=?,spent=? WHERE code=?",
                       (gated["number"], gated["submitted"], code))
            db.execute("UPDATE clearances SET calibration=7 WHERE code=?", (code,))
        findings = self.gate.local("inspect", {})["findings"]
        self.assertIn({"group": "clearance", "key": code, "reason": "calibration"}, findings)
        self.assertIn({"group": "job", "key": str(gated["number"]), "reason": "clearance_calibration"}, findings)

    def test_failed_reservation_does_not_spend_single_clearance(self):
        capability, second = self.gated(mode="single")
        self.earn(capability)
        code = self.call("clearances", {})["items"][0]["code"]
        filler_a = self.trial.reserve(capability, "filler-a")
        self.trial.reserve(capability, "filler-b")
        with self.rejected("capacity"):
            self.trial.reserve(second, "gated", COMPARE)
        self.assertIsNone(self.call("clearance-state", {"clearance": code})["spent_job"])
        self.call("cancel-job", {"job": filler_a["number"]})
        gated = self.trial.reserve(second, "gated", COMPARE)
        self.assertEqual(gated["clearance"], code)
        detail = self.call("clearance-state", {"clearance": code})
        self.assertEqual(detail["spent_job"], gated["number"])
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_recalibration_blocks_old_clearance_but_keeps_finished_results(self):
        capability, second = self.gated()
        self.earn(capability)
        code = self.call("clearances", {})["items"][0]["code"]
        done_job = self.trial.reserve(second, "gated-done", COMPARE)
        worker.once(self.gate, "advanced")
        pending = self.trial.reserve(second, "gated-pending", COMPARE)
        changed = self.gate.local("recalibrate-bench", {"bench": "sample-one", "reason": "周期校准"})
        self.assertEqual(changed["calibration"], 2)
        self.assertEqual(self.state(pending["number"])["failure"], "calibration_changed")
        with self.rejected("clearance"):
            self.trial.reserve(second, "gated-more", COMPARE)
        detail = self.call("clearance-state", {"clearance": code})
        self.assertEqual((detail["valid"], detail["current_calibration"]), (False, 2))
        result = self.call("job-result", {"job": done_job["number"]})
        self.assertEqual(result["data"]["output"]["metric"], "weight")
        receipt = self.call("job-receipt", {"job": done_job["number"]})
        self.assertTrue(self.gate.local("verify-receipt", receipt)["valid"])
        self.earn(capability, "self-check-2", "checker-2")
        fresh = [i for i in self.call("clearances", {})["items"] if i["calibration"] == 2]
        self.assertEqual(len(fresh), 1)
        more = self.trial.reserve(second, "gated-more", COMPARE)
        self.assertEqual(more["clearance"], fresh[0]["code"])
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_inflight_work_is_stopped_by_recalibration(self):
        capability, second = self.gated()
        self.earn(capability)
        gated = self.trial.reserve(second, "gated", COMPARE)
        claim = self.claim()
        self.assertEqual(claim["job"], gated["number"])
        self.gate.local("recalibrate-bench", {"bench": "sample-one", "reason": "偏差校正"})
        with self.rejected("claim_stale"):
            self.finish(claim)
        self.assertEqual(self.state(gated["number"])["failure"], "calibration_changed")
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_interrupted_gated_job_resumes_without_respending(self):
        capability, second = self.gated(mode="single")
        self.earn(capability)
        code = self.call("clearances", {})["items"][0]["code"]
        gated = self.trial.reserve(second, "gated", COMPARE)
        first = self.claim("worker-a")
        self.assertEqual(first["job"], gated["number"])
        self.advance(15)
        resumed = self.claim("worker-b")
        self.assertEqual((resumed["job"], resumed["generation"]), (gated["number"], 2))
        self.finish(resumed)
        detail = self.call("clearance-state", {"clearance": code})
        self.assertEqual(detail["spent_job"], gated["number"])
        self.assertEqual([j["number"] for j in detail["opened"]], [gated["number"]])
        self.assertEqual(self.state(gated["number"])["state"], "done")
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_safety_seat_traces_clearance_scope(self):
        capability, second = self.gated()
        check = self.earn(capability)
        code = self.call("clearances", {})["items"][0]["code"]
        self.trial.reserve(second, "gated", COMPARE)
        worker.once(self.gate, "advanced")
        page = self.call("clearances", {}, "reviewer")
        self.assertEqual([i["code"] for i in page["items"]], [code])
        detail = self.call("clearance-state", {"clearance": code}, "reviewer")
        self.assertEqual((detail["job"], detail["grant"]), (check["number"], "trial-one"))
        self.assertEqual([j["call"] for j in detail["opened"]], ["gated"])
        self.assertEqual(self.call("clearance-state", {"clearance": code}, "keeper")["code"], code)
        self.assertEqual(self.call("clearance-state", {"clearance": code})["code"], code)
        self.trial.add("inside-safety", "lab", "safety")
        self.trial.add("applicant-safety", "factory", "safety")
        for actor in ("inside-safety", "applicant-safety"):
            self.assertEqual(self.call("clearances", {}, actor)["items"], [])
            with self.rejected("unknown"):
                self.call("clearance-state", {"clearance": code}, actor)
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_plain_window_has_no_gate(self):
        ticket = self.prepare()
        job = self.trial.reserve(ticket, "plain")
        self.assertIsNone(job["clearance"])
        worker.once(self.gate, "plain-worker")
        self.assertEqual(self.call("clearances", {})["items"], [])
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_cycle_model_selfcheck_gates_process_estimates(self):
        self.gate.local("add-bench", {"bench": "cycle", "org": "lab", "adapter": "cycle-model",
                                      "title": "试用节拍", "parallel": 1})
        self.trial.window("cycle-window", bench="cycle", operations=["check-capacity", "estimate-cycle"],
                          selfcheck={"operation": "check-capacity", "mode": "reusable",
                                     "opens": ["estimate-cycle"]})
        self.trial.request("cycle-grant", window="cycle-window", operation="estimate-cycle",
                           purpose="估算合成工序节拍")
        self.trial.approve("cycle-grant")
        ticket = self.trial.ticket("cycle-grant")
        plan = {"steps": [{"cell": "packing", "units": 3}], "repetitions": 2}
        with self.rejected("clearance"):
            self.trial.reserve(ticket, "plan", plan)
        self.trial.request("check-grant", window="cycle-window", operation="check-capacity",
                           purpose="低影响自检")
        self.trial.approve("check-grant")
        check_ticket = self.trial.ticket("check-grant")
        self.trial.reserve(check_ticket, "capacity-check", {"cell": "packing", "units": 10, "seconds": 120})
        worker.once(self.gate, "cycle-worker", "cycle")
        gated = self.trial.reserve(ticket, "plan", plan)
        self.assertIsNotNone(gated["clearance"])
        worker.once(self.gate, "cycle-worker", "cycle")
        out = self.call("job-result", {"job": gated["number"]})["data"]["output"]
        self.assertEqual(out["all_seconds"], 42)
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_selfcheck_declaration_is_validated(self):
        with self.rejected("value"):
            self.trial.window(selfcheck={"operation": "read-sensors", "mode": "reusable",
                                         "opens": ["read-sensors"]})
        with self.rejected("value"):
            self.trial.window(selfcheck={"operation": "read-sensors", "mode": "forever",
                                         "opens": ["compare-batch"]})
        with self.rejected("value"):
            self.trial.window(selfcheck={"operation": "read-sensors", "mode": "single",
                                         "opens": ["check-capacity"]})
        with self.rejected("shape"):
            self.trial.window(selfcheck={"operation": "read-sensors", "opens": ["compare-batch"]})
        self.assertEqual(self.call("windows", {})["items"], [])

    def test_window_and_grant_expose_selfcheck_policy(self):
        self.trial.window(selfcheck=SELF)
        brief = self.call("windows", {})["items"][0]
        self.assertEqual(brief["selfcheck"], SELF)
        self.trial.request("trial-two", operation="compare-batch", purpose="核对合成批次差异")
        state = self.call("grant-state", {"grant": "trial-two"})
        self.assertEqual(state["selfcheck"], SELF)

    def test_recalibrate_requires_active_bench(self):
        self.gate.local("stop-bench", {"bench": "sample-one", "reason": "停用"})
        with self.rejected("closed"):
            self.gate.local("recalibrate-bench", {"bench": "sample-one", "reason": "校准"})
