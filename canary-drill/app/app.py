"""灰度放量演练 Flask 应用。

业务规则（与需求逐条对应）：
1. 新版流量从 10% 起，每轮按当前比例把 10 笔样例请求分给新/旧版。
2. 回执按 request_id 唯一约束，以首个回执为准；重复回填被拒绝。
3. 轮次发出后 30 秒截止；截止时刻及之后送达的回执标记 late=1，仅留档不参与判定。
4. 截止时间内收齐 10 笔且新版失败率 <= 旧版，确认后档位 +10 个百分点；
   超时或超标则本轮留在原档（expired/rejected），可重新开采样。
5. 放量到 100% 停止，不再开新轮。
6. 轮次收尾（确认 / 置超时 / 自动超时）都走 BEGIN IMMEDIATE 事务 +
   "仅 open 可关闭"的条件更新：先成功关闭的一方决定结论与档位，
   同轮后续的确认或置超时只会收到"轮次已关闭"。
7. 确认即使早于截止发出，只要真正拿到写锁开始写入时已经到达/超过截止，
   也按超时处理，绝不推进档位。
8. 回执始终挂在"请求发出时的轮次和版本"上（requests 行不可变），
   换轮后的旧回执天然无法影响新轮判定。
"""
from __future__ import annotations

import math
import os
import sqlite3
from datetime import datetime, timedelta, timezone

from flask import Flask, jsonify, render_template, request

from .db import db_cursor, get_conn, init_db

WINDOW_SECONDS = int(os.environ.get("CANARY_WINDOW_SECONDS", "30"))
SAMPLE_SIZE = 10
STEP_PCT = 10

app = Flask(__name__)

STATUS_LABELS = {
    "open": "进行中",
    "confirmed": "已确认放量",
    "rejected": "已判超标",
    "expired": "已超时",
}


def now_dt() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    # 保留微秒：截止边界判定不能因为截断到秒而提前失准。
    return dt.isoformat(timespec="microseconds")


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


# ---------------------------------------------------------------------------
# 内部工具
# ---------------------------------------------------------------------------

def split_counts(rollout_pct: int) -> tuple[int, int]:
    """按当前比例拆分 10 笔样例：返回 (新版笔数, 旧版笔数)。"""
    new_n = math.floor(rollout_pct / 100 * SAMPLE_SIZE + 1e-9)
    return new_n, SAMPLE_SIZE - new_n


def due_round_ids(conn: sqlite3.Connection, now: datetime) -> list[int]:
    """已到截止时间仍 open 的轮次 id。

    在 Python 里解析比较，避免 SQLite 字符串/浮点比较带来的精度与格式问题
    （历史数据可能是秒精度，新数据是微秒精度）。
    """
    rows = conn.execute(
        "SELECT id, deadline_at FROM rounds WHERE status = 'open'"
    ).fetchall()
    return [r["id"] for r in rows if parse_ts(r["deadline_at"]) <= now]


def sweep_expired(conn: sqlite3.Connection, now: datetime) -> int:
    """把已到截止时间仍 open 的轮次置为 expired（留在原档，可重开采样）。

    条件更新天然幂等：已经由确认/置超时关闭的轮次不会被覆盖。
    """
    swept = 0
    for round_id in due_round_ids(conn, now):
        cur = conn.execute(
            """
            UPDATE rounds
               SET status = 'expired',
                   closed_at = ?,
                   decision_note = '超过 ' || ? || ' 秒未收齐回执，留在 '
                                    || rollout_pct || '% 档，可重开采样'
             WHERE id = ? AND status = 'open'
            """,
            (iso(now), WINDOW_SECONDS, round_id),
        )
        swept += cur.rowcount
    return swept


def closed_payload(row: sqlite3.Row) -> dict:
    """轮次已被别的一方关闭时的统一提示：只说明轮次已关闭，不再改结论。"""
    label = STATUS_LABELS.get(row["status"], row["status"])
    return {
        "ok": False,
        "closed": True,
        "status": row["status"],
        "rollout_pct": row["rollout_pct"],
        "error": (
            f"轮次已关闭（{label}），本轮结论与档位已由先成功关闭的一方确定，"
            "确认/置超时不再生效"
        ),
    }


def lock_busy_payload():
    """写锁等待超时：操作没有落库，轮次状态不变，可安全重试。"""
    return jsonify({
        "ok": False,
        "error": "数据库写锁繁忙，本次操作未生效（轮次状态未改变），请稍后重试",
    }), 503


def close_as_expired(conn: sqlite3.Connection, row: sqlite3.Row, now: datetime,
                     prefix: str) -> bool:
    """按超时关闭本轮；仍用 status='open' 条件兜底，绝不覆盖先到的结论。"""
    note = f"{prefix}留在 {row['rollout_pct']}% 档，可重开采样"
    cur = conn.execute(
        "UPDATE rounds SET status = 'expired', closed_at = ?, decision_note = ? "
        "WHERE id = ? AND status = 'open'",
        (iso(now), note, row["id"]),
    )
    return cur.rowcount == 1


def confirm_timeout_prefix(arrived: datetime, deadline: datetime) -> str:
    if arrived < deadline:
        return (
            "确认在截止前发出，但等到截止之后才获得写锁开始写入，按超时处理；"
        )
    return "确认在截止时刻及之后送达，按超时处理；"


def expire_on_confirm(conn: sqlite3.Connection, row: sqlite3.Row, at: datetime,
                      arrived: datetime) -> tuple:
    """确认路径遇到截止后的统一收尾：按超时关闭后返回 409。"""
    if not close_as_expired(conn, row, at, confirm_timeout_prefix(arrived, parse_ts(row["deadline_at"]))):
        # 条件更新没生效：说明这一瞬间已被别的一方关闭，按"轮次已关闭"返回。
        fresh = conn.execute("SELECT * FROM rounds WHERE id = ?", (row["id"],)).fetchone()
        return jsonify(closed_payload(fresh)), 409
    return jsonify({
        "ok": False,
        "status": "expired",
        "error": "已过截止时间，本轮按超时处理，留在原档，可重开采样",
    }), 409


def round_progress(conn: sqlite3.Connection, row: sqlite3.Row, now: datetime) -> dict:
    stats = {}
    for version in ("new", "old"):
        total = row["new_n"] if version == "new" else row["old_n"]
        received = conn.execute(
            "SELECT COUNT(*) c FROM receipts r JOIN requests q ON q.id = r.request_id "
            "WHERE r.round_id = ? AND r.late = 0 AND q.version = ?",
            (row["id"], version),
        ).fetchone()["c"]
        fail = conn.execute(
            "SELECT COUNT(*) c FROM receipts r JOIN requests q ON q.id = r.request_id "
            "WHERE r.round_id = ? AND r.late = 0 AND q.version = ? AND r.success = 0",
            (row["id"], version),
        ).fetchone()["c"]
        late = conn.execute(
            "SELECT COUNT(*) c FROM receipts r JOIN requests q ON q.id = r.request_id "
            "WHERE r.round_id = ? AND r.late = 1 AND q.version = ?",
            (row["id"], version),
        ).fetchone()["c"]
        stats[version] = {
            "total": total,
            "received": received,
            "pending": max(0, total - received - late),
            "success": received - fail,
            "fail": fail,
            "late": late,
            "fail_rate": (fail / received) if received else None,
        }

    req_rows = conn.execute(
        """
        SELECT q.id, q.idx, q.label, q.version,
               r.success AS r_success, r.late AS r_late, r.received_at AS r_at
          FROM requests q
          LEFT JOIN receipts r ON r.request_id = q.id
         WHERE q.round_id = ?
         ORDER BY q.idx
        """,
        (row["id"],),
    ).fetchall()
    requests_out = [
        {
            "request_id": q["id"],
            "idx": q["idx"],
            "label": q["label"],
            "version": q["version"],
            "receipt": None
            if q["r_at"] is None
            else {
                "success": bool(q["r_success"]),
                "late": bool(q["r_late"]),
                "received_at": q["r_at"],
            },
        }
        for q in req_rows
    ]

    deadline = parse_ts(row["deadline_at"])
    seconds_left = max(0, int((deadline - now).total_seconds()))
    all_received = (
        stats["new"]["received"] == stats["new"]["total"]
        and stats["old"]["received"] == stats["old"]["total"]
    )
    return {
        "id": row["id"],
        "seq": row["seq"],
        "rollout_pct": row["rollout_pct"],
        "new_n": row["new_n"],
        "old_n": row["old_n"],
        "status": row["status"],
        "opened_at": row["opened_at"],
        "deadline_at": row["deadline_at"],
        "closed_at": row["closed_at"],
        "decision_note": row["decision_note"],
        "seconds_left": seconds_left,
        "deadline_passed": now >= deadline,
        "all_received": all_received,
        "progress": stats,
        "requests": requests_out,
    }


def read_state(conn: sqlite3.Connection, now: datetime) -> dict:
    meta = conn.execute("SELECT * FROM meta WHERE id = 1").fetchone()
    round_rows = conn.execute("SELECT * FROM rounds ORDER BY seq").fetchall()
    rounds_out = [round_progress(conn, r, now) for r in round_rows]
    current = next((r for r in rounds_out if r["status"] == "open"), None)
    return {
        "server_time": iso(now),
        "window_seconds": WINDOW_SECONDS,
        "rollout_pct": meta["rollout_pct"],
        "finished": bool(meta["finished"]),
        "current": current,
        # 没有进行中的轮次时，页面仍展示最近一轮，便于查看/补录晚到回执。
        "latest": rounds_out[-1] if rounds_out else None,
        "rounds": rounds_out,
    }


def build_state() -> dict:
    conn = get_conn()
    try:
        now = now_dt()
        # 常规轮询只读；仅当确实存在已过截止仍 open 的轮次时，才升级为
        # IMMEDIATE 事务去关轮，避免每秒轮询都抢写锁、拖慢收尾操作。
        if not due_round_ids(conn, now):
            return read_state(conn, now)
        conn.execute("BEGIN IMMEDIATE")
        now = now_dt()
        sweep_expired(conn, now)
        state = read_state(conn, now)
        conn.commit()
        return state
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 页面
# ---------------------------------------------------------------------------

@app.get("/")
def index():
    return render_template("index.html", window_seconds=WINDOW_SECONDS)


@app.get("/api/state")
def api_state():
    return jsonify(build_state())


@app.errorhandler(sqlite3.OperationalError)
def handle_db_busy(err: sqlite3.OperationalError):
    """写锁等待超时（多 worker 长时间排队时）：明确告知未生效，避免误以为已收尾。"""
    if "locked" in str(err).lower() or "busy" in str(err).lower():
        return lock_busy_payload()
    app.logger.error("数据库操作失败: %s", err)
    return jsonify({"ok": False, "error": "数据库操作失败，本次操作未生效"}), 500


# ---------------------------------------------------------------------------
# 开轮：按当前档位拆 10 笔样例
# ---------------------------------------------------------------------------

@app.post("/api/rounds/open")
def api_open_round():
    # IMMEDIATE：避免两个页面同时点"开一轮"各开出一轮。
    with db_cursor(immediate=True) as conn:
        now = now_dt()
        sweep_expired(conn, now)
        meta = conn.execute("SELECT * FROM meta WHERE id = 1").fetchone()
        if meta["finished"]:
            return jsonify({"ok": False, "error": "已放量到 100%，演练结束"}), 409
        open_row = conn.execute(
            "SELECT id FROM rounds WHERE status = 'open'"
        ).fetchone()
        if open_row:
            return jsonify({"ok": False, "error": "已有进行中的轮次，请先收齐并确认或等待超时"}), 409

        pct = meta["rollout_pct"]
        new_n, old_n = split_counts(pct)
        last_seq = conn.execute("SELECT COALESCE(MAX(seq), 0) s FROM rounds").fetchone()["s"]
        seq = last_seq + 1
        deadline = now + timedelta(seconds=WINDOW_SECONDS)
        cur = conn.execute(
            "INSERT INTO rounds(seq, rollout_pct, new_n, old_n, opened_at, deadline_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (seq, pct, new_n, old_n, iso(now), iso(deadline)),
        )
        round_id = cur.lastrowid
        for i in range(SAMPLE_SIZE):
            version = "new" if i < new_n else "old"
            conn.execute(
                "INSERT INTO requests(round_id, version, idx, label) VALUES (?, ?, ?, ?)",
                (round_id, version, i, f"R{seq}-{i + 1:02d}-{version}"),
            )
    return jsonify({"ok": True, "state": build_state()})


# ---------------------------------------------------------------------------
# 回填回执：首个为准；截止时刻及之后 / 轮次已关闭时到达的回执标记 late，仅留档
# ---------------------------------------------------------------------------

@app.post("/api/requests/<int:request_id>/receipt")
def api_receipt(request_id: int):
    payload = request.get_json(silent=True) or {}
    if "success" not in payload or not isinstance(payload["success"], bool):
        return jsonify({"ok": False, "error": "请求体需要布尔字段 success"}), 400

    arrived = now_dt()
    with db_cursor(immediate=True) as conn:
        # 用拿到写锁的时间推进超时扫描，避免长等待期间过期轮仍被当成 open。
        locked_at = now_dt()
        sweep_expired(conn, locked_at)
        req_row = conn.execute(
            "SELECT q.id, q.round_id, q.version, r.status AS round_status, "
            "       r.deadline_at AS deadline_at, r.closed_at AS closed_at "
            "FROM requests q JOIN rounds r ON r.id = q.round_id WHERE q.id = ?",
            (request_id,),
        ).fetchone()
        if req_row is None:
            return jsonify({"ok": False, "error": "样例请求不存在"}), 404

        existed = conn.execute(
            "SELECT id FROM receipts WHERE request_id = ?", (request_id,)
        ).fetchone()
        if existed:
            return jsonify({"ok": False, "error": "该笔已有回执，以首个回执为准，重复回填被忽略"}), 409

        # 晚到判定以"送达时刻"为准：
        # - 送达时已到/过了截止：晚到；
        # - 送达时轮次已被别的一方关闭：晚到；
        # - 截止前送达、只是排队等到截止后才写入：仍算有效（不算它的错），
        #   但轮次结论已由先关闭的一方决定，不会因此改档。
        deadline = parse_ts(req_row["deadline_at"])
        closed_at = parse_ts(req_row["closed_at"]) if req_row["closed_at"] else None
        late = 1 if (
            arrived >= deadline
            or (closed_at is not None and arrived >= closed_at)
        ) else 0
        try:
            conn.execute(
                "INSERT INTO receipts(request_id, round_id, version, success, late, received_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    request_id,
                    req_row["round_id"],
                    req_row["version"],
                    1 if payload["success"] else 0,
                    late,
                    iso(arrived),
                ),
            )
        except sqlite3.IntegrityError:
            # 并发回填同一笔：唯一约束兜底，只有第一个成功
            return jsonify({"ok": False, "error": "该笔已有回执，以首个回执为准"}), 409

    return jsonify({"ok": True, "late": bool(late), "state": build_state()})


# ---------------------------------------------------------------------------
# 确认放量：IMMEDIATE 事务串行化；截止后一律按超时关闭
# ---------------------------------------------------------------------------

@app.post("/api/rounds/<int:round_id>/confirm")
def api_confirm(round_id: int):
    arrived = now_dt()
    with db_cursor(immediate=True) as conn:
        # 写锁到手的时间即"真正有机会写入"的时间；等待跨过截止就按超时处理。
        locked_at = now_dt()
        row = conn.execute("SELECT * FROM rounds WHERE id = ?", (round_id,)).fetchone()
        if row is None:
            return jsonify({"ok": False, "error": "轮次不存在"}), 404
        if row["status"] != "open":
            return jsonify(closed_payload(row)), 409

        deadline = parse_ts(row["deadline_at"])
        if locked_at >= deadline:
            return expire_on_confirm(conn, row, locked_at, arrived)

        counts = conn.execute(
            """
            SELECT q.version,
                   SUM(CASE WHEN r.late = 0 THEN 1 ELSE 0 END) AS received,
                   SUM(CASE WHEN r.late = 0 AND r.success = 0 THEN 1 ELSE 0 END) AS fail
              FROM requests q LEFT JOIN receipts r ON r.request_id = q.id
             WHERE q.round_id = ?
             GROUP BY q.version
            """,
            (round_id,),
        ).fetchall()
        stat = {c["version"]: (c["received"] or 0, c["fail"] or 0) for c in counts}
        new_recv, new_fail = stat.get("new", (0, 0))
        old_recv, old_fail = stat.get("old", (0, 0))
        total_recv = new_recv + old_recv

        # 统计期间若已到截止，仍然按超时处理（不推进档位）。
        final_at = now_dt()
        if final_at >= deadline:
            return expire_on_confirm(conn, row, final_at, arrived)

        if total_recv < SAMPLE_SIZE:
            return jsonify(
                {"ok": False, "error": f"回执未收齐（{total_recv}/{SAMPLE_SIZE}），值班员需等本档结果齐全再放量"}
            ), 409

        new_rate = new_fail / new_recv if new_recv else 0.0
        old_rate = old_fail / old_recv if old_recv else 0.0
        note = (
            f"{WINDOW_SECONDS}s 内收齐 10 笔；新版失败 {new_fail}/{new_recv}"
            f"（{new_rate:.0%}），旧版失败 {old_fail}/{old_recv}（{old_rate:.0%}）"
        )

        if new_rate > old_rate:
            cur = conn.execute(
                "UPDATE rounds SET status = 'rejected', closed_at = ?, decision_note = ? "
                "WHERE id = ? AND status = 'open'",
                (iso(final_at), note + "；新版失败率高于旧版，留在原档，可重开采样", round_id),
            )
            if cur.rowcount != 1:
                fresh = conn.execute("SELECT * FROM rounds WHERE id = ?", (round_id,)).fetchone()
                return jsonify(closed_payload(fresh)), 409
            return jsonify(
                {"ok": False, "error": f"新版失败率 {new_rate:.0%} 高于旧版 {old_rate:.0%}，留在原档"}
            ), 409

        meta = conn.execute("SELECT * FROM meta WHERE id = 1").fetchone()
        next_pct = min(100, meta["rollout_pct"] + STEP_PCT)
        finished = 1 if next_pct >= 100 else 0
        cur = conn.execute(
            "UPDATE rounds SET status = 'confirmed', closed_at = ?, decision_note = ? "
            "WHERE id = ? AND status = 'open'",
            (iso(final_at), note + f"；满足条件，放量 {meta['rollout_pct']}% -> {next_pct}%", round_id),
        )
        if cur.rowcount != 1:
            fresh = conn.execute("SELECT * FROM rounds WHERE id = ?", (round_id,)).fetchone()
            return jsonify(closed_payload(fresh)), 409
        conn.execute(
            "UPDATE meta SET rollout_pct = ?, finished = ? WHERE id = 1",
            (next_pct, finished),
        )

    return jsonify({"ok": True, "next_pct": next_pct, "state": build_state()})


# 测试/演练辅助：立即把进行中的轮次按超时关闭（正常情况下由截止时间自动触发）
@app.post("/api/rounds/<int:round_id>/expire")
def api_expire(round_id: int):
    with db_cursor(immediate=True) as conn:
        now = now_dt()
        row = conn.execute("SELECT * FROM rounds WHERE id = ?", (round_id,)).fetchone()
        if row is None:
            return jsonify({"ok": False, "error": "轮次不存在"}), 404
        if row["status"] != "open":
            return jsonify(closed_payload(row)), 409

        deadline = parse_ts(row["deadline_at"])
        if now >= deadline:
            prefix = "超过截止时间后置超时；"
        else:
            prefix = "手动置超时（演练辅助）："
        if not close_as_expired(conn, row, now, prefix):
            fresh = conn.execute("SELECT * FROM rounds WHERE id = ?", (round_id,)).fetchone()
            return jsonify(closed_payload(fresh)), 409
    return jsonify({"ok": True, "state": build_state()})


init_db()
