"""自检资格由真实完成的工作签发，受理、领取与完成共同核对本轮校准。"""

from ..control import directory
from ..values import ident, integer, json_bytes, json_value, object_value, refuse


def code_for(job_number):
    return f"clr-{job_number}"


def issue(db, now, journal, slot, policy):
    calibration, = db.execute("SELECT calibration FROM benches WHERE code=?", (slot["bench"],)).fetchone()
    code = code_for(slot["number"])
    db.execute(
        """INSERT INTO clearances(code,job,peer,bench,calibration,grant_code,operation,mode,opens,created)
           VALUES(?,?,?,?,?,?,?,?,?,?)""",
        (code, slot["number"], slot["peer"], slot["bench"], calibration, slot["grant_code"],
         slot["operation"], policy["mode"], json_bytes(policy["opens"]), now),
    )
    journal.record(db, now, "scheduler", "clearance-issued", code,
                   {"job": slot["number"], "peer": slot["peer"], "bench": slot["bench"],
                    "calibration": calibration, "grant": slot["grant_code"],
                    "operation": slot["operation"], "mode": policy["mode"], "opens": policy["opens"]})
    return code


def usable(db, peer, grant):
    rows = db.execute(
        """SELECT c.* FROM clearances c JOIN benches b ON b.code=c.bench
           WHERE c.peer=? AND c.bench=? AND c.calibration=b.calibration
           ORDER BY c.created, c.code""",
        (peer.code, grant["bench"]),
    ).fetchall()
    candidates = [row for row in rows if grant["operation"] in json_value(row["opens"])]
    for row in candidates:
        if row["mode"] == "reusable":
            return row
    for row in candidates:
        if row["spent_job"] is None:
            return row
    refuse("clearance", "缺少由真实自检取得且与本次校准相符的资格")


def spend(db, now, earned, job_number):
    if earned["mode"] != "single":
        return
    updated = db.execute(
        "UPDATE clearances SET spent_job=?,spent=? WHERE code=? AND spent_job IS NULL",
        (job_number, now, earned["code"]),
    ).rowcount
    if updated != 1:
        refuse("integrity", "一次性自检资格的消耗记录不一致")


def stale(db, slot):
    code = slot["clearance"]
    if code is None:
        return None
    row = db.execute(
        """SELECT c.calibration AS earned,b.calibration AS current
           FROM clearances c JOIN benches b ON b.code=c.bench WHERE c.code=?""",
        (code,),
    ).fetchone()
    if row is None or row["earned"] != row["current"]:
        return "calibration_changed"
    return None


def scope(peer):
    if peer.role == "partner":
        return "c.peer=?", (peer.code,)
    if peer.role == "steward":
        return "b.org=?", (peer.org,)
    directory.role(peer, "safety")
    return "b.org!=? AND u.org!=?", (peer.org, peer.org)


def fetch(db, code):
    return db.execute(
        """SELECT c.*,b.org AS bench_org,b.calibration AS current_calibration,u.org AS peer_org
           FROM clearances c JOIN benches b ON b.code=c.bench JOIN peers u ON u.code=c.peer
           WHERE c.code=?""",
        (ident(code, "自检资格"),),
    ).fetchone()


def viewer(peer, row):
    if peer.code == row["peer"] or (peer.role == "steward" and peer.org == row["bench_org"]):
        return
    if peer.role == "safety" and peer.org not in {row["bench_org"], row["peer_org"]}:
        return
    refuse("unknown", "没有可办理的自检资格")


def brief(row):
    return {"code": row["code"], "job": row["job"], "peer": row["peer"], "bench": row["bench"],
            "operation": row["operation"], "mode": row["mode"], "calibration": row["calibration"],
            "created": row["created"], "spent_job": row["spent_job"],
            "valid": row["calibration"] == row["current_calibration"]}


def listing(db, peer, now, raw, journal):
    object_value(raw, optional=("after", "limit", "bench"))
    after = ident(raw["after"], "资格页起点") if "after" in raw else ""
    size = integer(raw.get("limit", 25), "页长", 1, 60)
    condition, credentials = scope(peer)
    where, params = ["c.code>?", f"({condition})"], [after, *credentials]
    if "bench" in raw:
        where.append("c.bench=?")
        params.append(ident(raw["bench"], "联调台"))
    rows = db.execute(
        f"""SELECT c.*,b.calibration AS current_calibration FROM clearances c
            JOIN benches b ON b.code=c.bench JOIN peers u ON u.code=c.peer
            WHERE {' AND '.join(where)} ORDER BY c.code LIMIT ?""",
        (*params, size + 1),
    ).fetchall()
    items = [brief(row) for row in rows[:size]]
    return {"items": items, "next": items[-1]["code"] if len(rows) > size else None}


def view(db, peer, now, raw, journal):
    object_value(raw, ("clearance",))
    row = fetch(db, raw["clearance"])
    if row is None:
        refuse("unknown", "没有可办理的自检资格")
    viewer(peer, row)
    opened = db.execute(
        """SELECT number,call,operation,state,submitted,deadline,attempts,failure
           FROM jobs WHERE clearance=? ORDER BY number""",
        (row["code"],),
    ).fetchall()
    return brief(row) | {
        "grant": row["grant_code"], "opens": json_value(row["opens"]),
        "current_calibration": row["current_calibration"], "spent": row["spent"],
        "opened": [dict(one) for one in opened],
    }
