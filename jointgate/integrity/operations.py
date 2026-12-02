"""从持久启动、转移和结果证据独立回放每项操作。"""

from ..control import gate, limits
from ..execution import lifecycle, models
from ..values import digest, json_value
from .authorities import exactly, issue


def merged_events(parts):
    names = ("job-reserved", "job-claimed", "job-transition", "job-done")
    return sorted((item for kind in names for item in parts.get(kind, ())), key=lambda item: item["ordinal"])


def replay(row, parts, attempts):
    state, generation, changed = None, 0, None
    latest = None
    failure = None
    for item in merged_events(parts):
        facts, now = item["facts"], item["at"]
        kind = item["kind"]
        if kind == "job-reserved":
            if state is not None:
                return "duplicate_reservation"
            state = "reserved"
        elif kind == "job-claimed":
            generation += 1
            if state != "reserved" or facts["generation"] != generation or generation > lifecycle.MAX_ATTEMPTS:
                return "claim_order"
            attempt = attempts.get(generation)
            if not attempt or (attempt["worker"], attempt["claimed"], attempt["until"], attempt["fence_hash"]) != (
                item["actor"], now, facts["until"], facts["fence_hash"],
            ):
                return "claim_evidence"
            if not now < attempt["until"] <= row["deadline"]:
                return "claim_scope"
            latest = attempt
            state = "working"
        elif kind == "job-transition":
            target = facts["to"]
            if (state not in lifecycle.ACTIVE or state != facts["from"] or facts["attempts"] != generation
                    or target not in {"reserved", "expired", "failed", "stopped"}):
                return "transition"
            if state == "working" and (latest["ended"], latest["outcome"]) != (now, facts["reason"]):
                return "attempt_close"
            if target in {"reserved", "failed"}:
                exhausted = generation >= lifecycle.MAX_ATTEMPTS
                if state != "working" or (target == "failed") != exhausted:
                    return "recovery"
                if facts["reason"] == "claim_expired":
                    if latest["until"] > now:
                        return "recovery_time"
                elif facts["reason"] != "worker_yield" or item["actor"] != latest["worker"] or latest["until"] <= now:
                    return "recovery_authority"
            if target == "expired":
                if facts["reason"] not in {"grant_time", "job_deadline"} or now < row["deadline"]:
                    return "expiration"
            elif target == "stopped":
                if facts["reason"] not in {"grant_closed", "peer_closed", "bench_closed", "window_closed",
                                           "partner_canceled", "calibration_changed"}:
                    return "stop_reason"
                expected_actor = row["peer"] if facts["reason"] == "partner_canceled" else "scheduler"
                if item["actor"] != expected_actor:
                    return "stop_authority"
            failure = facts["reason"] if target != "reserved" else None
            state = target
        else:
            if (state != "working" or facts["generation"] != generation or now >= latest["until"]
                    or item["actor"] != latest["worker"] or (latest["ended"], latest["outcome"]) != (now, "done")):
                return "completion"
            state = "done"
        changed = now
    if (state, generation, changed) != (row["state"], row["attempts"], row["changed"]) or len(attempts) != generation:
        return "head"
    if failure != row["failure"]:
        return "terminal_reason"
    if state == "working":
        if (row["worker"], row["fence"], row["claim_until"]) != (
            latest["worker"], latest["fence_hash"], latest["until"],
        ) or latest["ended"] is not None:
            return "fence"
    elif any(row[key] is not None for key in ("worker", "fence", "claim_until")):
        return "fence_leak"
    return None


def jobs(db, events):
    holding, totals = {}, {}
    for row in db.execute(
        """SELECT j.*,t.issued,t.until,t.peer AS ticket_peer,t.grant_code AS ticket_grant,
                  r.quota,r.limits,r.operation AS grant_operation,s.bench AS grant_bench,s.selfcheck,
                  b.parallel,b.adapter
           FROM jobs j JOIN tickets t ON j.ticket=t.nonce JOIN requests r ON r.code=j.grant_code
           JOIN slots s ON s.code=r.slot JOIN benches b ON b.code=j.bench ORDER BY j.number"""
    ):
        label, key, bench = str(row["number"]), row["grant_code"], row["bench"]
        parts = events.get(label, {})
        reserved = exactly(parts, "job-reserved", row["peer"])
        arguments = json_value(row["args"])
        if not reserved or reserved["at"] != row["submitted"] or reserved["facts"] != {
            "grant": key, "ticket": row["ticket"], "args_hash": row["args_hash"],
            "deadline": row["deadline"], "call": row["call"], "clearance": row["clearance"],
        }:
            yield issue("job", label, "reservation")
        if (row["grant_code"], row["peer"], row["bench"], row["operation"]) != (
            row["ticket_grant"], row["ticket_peer"], row["grant_bench"], row["grant_operation"],
        ) or not row["issued"] <= row["submitted"] < row["deadline"] <= row["until"]:
            yield issue("job", label, "scope")
        if arguments != models.normalize(row["adapter"], row["operation"], arguments) or digest(arguments) != row["args_hash"]:
            yield issue("job", label, "input")
        limits.authorize_args(row["operation"], json_value(row["limits"]), arguments)
        policy = gate.policy(row)
        if gate.gates(policy, row["operation"]) != (row["clearance"] is not None):
            yield issue("job", label, "clearance")
        if row["clearance"] is not None:
            earned = db.execute("SELECT * FROM clearances WHERE code=?", (row["clearance"],)).fetchone()
            if (earned is None or earned["peer"] != row["peer"] or earned["bench"] != row["bench"]
                    or row["operation"] not in json_value(earned["opens"])):
                yield issue("job", label, "clearance_scope")
            elif reserved is not None:
                recalibrated = sum(1 for item in events.get(bench, {}).get("bench-recalibrated", ())
                                   if item["ordinal"] < reserved["ordinal"])
                if earned["calibration"] != 1 + recalibrated:
                    yield issue("job", label, "clearance_calibration")
                if (earned["mode"] == "single"
                        and (earned["spent_job"], earned["spent"]) != (row["number"], row["submitted"])):
                    yield issue("job", label, "clearance_spent")
        attempts = {attempt["generation"]: attempt for attempt in db.execute(
            "SELECT * FROM attempts WHERE job=? ORDER BY generation", (row["number"],)
        )}
        error = replay(row, parts, attempts)
        if error:
            yield issue("job", label, error)
        ended = exactly(parts, "job-done")
        if row["state"] == "done":
            computed = models.evaluate(row["adapter"], row["operation"], arguments)
            if (not ended or ended["facts"].get("result_hash") != digest(computed) or row["result"] is None
                    or json_value(row["result"]) != computed or row["failure"] is not None):
                yield issue("job", label, "result")
        elif row["result"] is not None or ended:
            yield issue("job", label, "unexpected_result")
        if row["state"] in lifecycle.ACTIVE:
            holding[bench] = holding.get(bench, 0) + 1
            if holding[bench] > row["parallel"]:
                yield issue("bench", bench, "capacity")
        totals[key] = totals.get(key, 0) + 1
        if totals[key] > row["quota"]:
            yield issue("grant", key, "quota")


def clearances(db, events):
    for row in db.execute(
        """SELECT c.*,j.state AS job_state,j.operation AS job_operation,j.peer AS job_peer,
                  j.bench AS job_bench,j.changed AS job_changed,s.selfcheck
           FROM clearances c JOIN jobs j ON j.number=c.job
           JOIN requests r ON r.code=j.grant_code JOIN slots s ON s.code=r.slot ORDER BY c.code"""
    ):
        code = row["code"]
        issued = exactly(events.get(code, {}), "clearance-issued", "scheduler")
        opens = json_value(row["opens"])
        facts = {"job": row["job"], "peer": row["peer"], "bench": row["bench"],
                 "calibration": row["calibration"], "grant": row["grant_code"],
                 "operation": row["operation"], "mode": row["mode"], "opens": opens}
        if not issued or issued["at"] != row["created"] or issued["facts"] != facts:
            yield issue("clearance", code, "issue")
        policy = gate.policy(row)
        origin = (row["job_state"] == "done" and row["job_changed"] == row["created"]
                  and (row["job_operation"], row["job_peer"], row["job_bench"]) == (
                      row["operation"], row["peer"], row["bench"])
                  and policy is not None and gate.selfcheck(policy, row["operation"])
                  and policy["mode"] == row["mode"] and policy["opens"] == opens)
        if not origin or row["mode"] not in ("single", "reusable"):
            yield issue("clearance", code, "origin")
        if issued is not None:
            recalibrated = sum(1 for item in events.get(row["bench"], {}).get("bench-recalibrated", ())
                               if item["ordinal"] < issued["ordinal"])
            if row["calibration"] != 1 + recalibrated:
                yield issue("clearance", code, "calibration")
        opened = db.execute("SELECT number,submitted FROM jobs WHERE clearance=? ORDER BY number",
                            (code,)).fetchall()
        if row["mode"] == "single":
            if len(opened) > 1:
                yield issue("clearance", code, "reuse")
            if opened:
                if (row["spent_job"], row["spent"]) != (opened[0]["number"], opened[0]["submitted"]):
                    yield issue("clearance", code, "spent")
            elif row["spent_job"] is not None or row["spent"] is not None:
                yield issue("clearance", code, "spent")
        elif row["spent_job"] is not None or row["spent"] is not None:
            yield issue("clearance", code, "spent")


def alerts(db, events):
    for row in db.execute("SELECT a.*,j.state,j.failure,j.changed FROM alerts a JOIN jobs j ON j.number=a.job"):
        number = str(row["ordinal"])
        parts = events.get(number, {})
        opened = (row["state"] == "failed" and row["reason"] == row["failure"] and row["opened"] == row["changed"])
        if not opened:
            yield issue("alert", number, "job")
        take = exactly(parts, "alert-assigned")
        close = exactly(parts, "alert-resolved")
        if bool(take) != bool(row["assigned"]) or (take and (take["actor"], take["at"] >= row["opened"]) != (row["assigned"], True)):
            yield issue("alert", number, "assignment")
        if bool(close) != (row["resolved"] is not None) or close and (
            close["actor"], close["at"], close["facts"].get("note"), close["facts"].get("job")
        ) != (row["assigned"], row["resolved"], row["resolution"], row["job"]):
            yield issue("alert", number, "resolution")
    missing = db.execute("""SELECT j.number FROM jobs j LEFT JOIN alerts a ON j.number=a.job
                            WHERE j.state='failed' AND a.job IS NULL""")
    for row in missing:
        yield issue("job", str(row["number"]), "missing_alert")


def references(db, events):
    for row in db.execute("SELECT * FROM idempotence ORDER BY peer,reference"):
        subject = row["peer"] + "/" + row["reference"]
        cached = exactly(events.get(subject, {}), "request-committed", row["peer"])
        if not cached or cached["at"] != row["submitted"] or (
            cached["facts"]["incoming"], cached["facts"]["result_hash"]
        ) != (row["incoming"], digest(json_value(row["result"]))):
            yield issue("reference", subject, "replay_binding")
