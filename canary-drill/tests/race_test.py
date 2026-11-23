#!/usr/bin/env python3 -I
"""轮次收尾竞态回归：真实 gunicorn（2 worker × 4 线程）下验证

  1. 确认与置超时并发收尾：先成功关闭的一方定结论与档位，另一方只收到"轮次已关闭"；
     同一轮后续的确认/置超时同样只提示已关闭，档位不再变化。
  2. 确认在截止前发出、但拿锁开始写入时已过截止：按超时处理，不推进档位。
  3. 截止时刻及之后送达的回执：留档并标 late，不计入有效进度。
  4. 超时后可在原档重开采样。

运行：
  PYTHONPATH=/tmp/pylibs CANARY_PYLIBS=/tmp/pylibs python3 -I tests/race_test.py
"""
from __future__ import annotations

import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

PORT = int(os.environ.get("CANARY_RACE_PORT", "18081"))
BASE = f"http://127.0.0.1:{PORT}"
PYLIBS = os.environ.get("CANARY_PYLIBS", "/tmp/pylibs")
WINDOW = int(os.environ.get("CANARY_RACE_WINDOW", "3"))
PASS, FAIL = 0, 0


def now():
    return datetime.now(timezone.utc)


def call(method, path, body=None, expect_error=False):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            payload = json.loads(resp.read())
            if expect_error:
                raise AssertionError(f"{path} 应失败却成功: {payload}")
            return payload
    except urllib.error.HTTPError as e:
        payload = json.loads(e.read())
        if not expect_error:
            raise AssertionError(f"{path} 意外失败: {e.code} {payload}")
        return e.code, payload


def wait_port(timeout=15):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", PORT), 0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError("gunicorn 未在预期时间内启动")


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def state():
    return call("GET", "/api/state")


def open_round():
    return call("POST", "/api/rounds/open")["state"]["current"]


def fill(cur, success=True):
    for q in cur["requests"]:
        call("POST", f"/api/requests/{q['request_id']}/receipt", {"success": success})


def round_by_seq(seq):
    return next(r for r in state()["rounds"] if r["seq"] == seq)


class Server:
    """每个场景独立 gunicorn + 干净库，避免档位/轮次串场。"""

    def __init__(self, db):
        self.db = db
        self.proc = None

    def __enter__(self):
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(self.db + suffix)
            except FileNotFoundError:
                pass
        env = dict(os.environ, CANARY_DB=self.db, CANARY_WINDOW_SECONDS=str(WINDOW),
                   PYTHONPATH=PYLIBS)
        project = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "gunicorn",
             "--bind", f"127.0.0.1:{PORT}", "--workers", "2", "--threads", "4",
             "wsgi:app"],
            cwd=project, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        wait_port()
        return self

    def __exit__(self, *exc):
        self.proc.send_signal(signal.SIGTERM)
        try:
            out = self.proc.communicate(timeout=10)[0]
        except subprocess.TimeoutExpired:
            self.proc.kill()
            out = self.proc.communicate()[0]
        if FAIL:
            print("\n--- gunicorn 输出 ---\n" + out)


# ---------------------------------------------------------------------------
# 场景 A：确认 vs 置超时 并发收尾
# ---------------------------------------------------------------------------

def scenario_confirm_vs_expire(db):
    print("场景A 并发收尾：确认 vs 置超时（先关闭者定结论，另一方只提示已关闭）")
    with Server(db):
        for attempt in range(6):
            st0 = state()
            pct_at_open = st0["rollout_pct"]
            cur = open_round()
            rid = cur["id"]
            seq = cur["seq"]
            fill(cur, success=True)
            barrier = threading.Barrier(2)
            outcomes = {}

            def do_confirm():
                barrier.wait()
                try:
                    call("POST", f"/api/rounds/{rid}/confirm")
                    outcomes["confirm"] = ("ok", None)
                except AssertionError as e:
                    outcomes["confirm"] = ("err", str(e))

            def do_expire():
                barrier.wait()
                try:
                    call("POST", f"/api/rounds/{rid}/expire")
                    outcomes["expire"] = ("ok", None)
                except AssertionError as e:
                    outcomes["expire"] = ("err", str(e))

            with ThreadPoolExecutor(2) as ex:
                list(ex.map(lambda f: f(), (do_confirm, do_expire)))

            st = state()
            r = next(x for x in st["rounds"] if x["seq"] == seq)
            winners = [k for k, v in outcomes.items() if v[0] == "ok"]
            ok = len(winners) == 1
            loser = None
            if ok:
                winner = winners[0]
                loser = "expire" if winner == "confirm" else "confirm"
                expect_status = "confirmed" if winner == "confirm" else "expired"
                expect_pct = pct_at_open + 10 if winner == "confirm" else pct_at_open
                ok = (
                    r["status"] == expect_status
                    and st["rollout_pct"] == expect_pct
                    and outcomes[loser][0] == "err"
                    and "轮次已关闭" in (outcomes[loser][1] or "")
                )
            check(
                f"第 {attempt + 1} 次：先成功方={winners} 结论/档位一致，失败方只提示已关闭",
                ok,
                f"status={r['status']} pct={st['rollout_pct']} outcomes={outcomes}",
            )

            # 同轮后续确认/置超时只提示已关闭，档位不再变化
            pct_before = st["rollout_pct"]
            status_before = r["status"]
            code1, p1 = call("POST", f"/api/rounds/{rid}/confirm", expect_error=True)
            code2, p2 = call("POST", f"/api/rounds/{rid}/expire", expect_error=True)
            st2 = state()
            check(
                "同轮后续确认/置超时均 409、标记 closed、档位与结论不变",
                code1 == 409 and code2 == 409
                and p1.get("closed") is True and p2.get("closed") is True
                and st2["rollout_pct"] == pct_before
                and round_by_seq(seq)["status"] == status_before,
                f"{code1}/{p1} {code2}/{p2} pct={st2['rollout_pct']}",
            )


# ---------------------------------------------------------------------------
# 场景 B：确认在截止前发出，等锁跨过截止 -> 按超时处理
# ---------------------------------------------------------------------------

def scenario_confirm_blocked_past_deadline(db):
    print("场景B 确认先到、等锁跨过截止 -> 按超时处理，不推进档位")
    with Server(db):
        cur = open_round()
        seq = cur["seq"]
        rid = cur["id"]
        fill(cur, success=True)

        # 用外部连接占住 SQLite 写锁，让确认请求排在锁上，等截止后再放行。
        blocker = sqlite3.connect(db, timeout=30, isolation_level=None)
        blocker.execute("PRAGMA journal_mode=WAL")
        blocker.execute("BEGIN IMMEDIATE")
        result = {}

        def do_confirm():
            try:
                result["data"] = call("POST", f"/api/rounds/{rid}/confirm", expect_error=True)
            except BaseException as e:  # 记录任何异常，便于对比修复前/后
                result["data"] = ("exc", f"{type(e).__name__}: {e}")

        t = threading.Thread(target=do_confirm)
        t.start()
        time.sleep(0.5)  # 确认请求已送达并排在写锁上（此时仍在窗口内）
        time.sleep(WINDOW + 0.6)  # 等待跨过截止
        blocker.execute("ROLLBACK")
        blocker.close()
        t.join(timeout=30)

        code, payload = result["data"]
        st = state()
        r = next(x for x in st["rounds"] if x["seq"] == seq)
        check("跨截止的确认未成功且返回 409", code == 409, f"{code} {payload}")
        check("轮次按超时关闭（expired）", r["status"] == "expired", r["status"])
        check("档位未推进（仍 10%）", st["rollout_pct"] == 10, st["rollout_pct"])
        check(
            "判定记录说明等锁跨截止",
            "等" in r["decision_note"] and "截止" in r["decision_note"],
            r["decision_note"],
        )

        cur2 = open_round()
        check(
            "超时后可在原档重开采样",
            cur2 is not None and cur2["rollout_pct"] == 10,
            str(cur2 and cur2["rollout_pct"]),
        )


# ---------------------------------------------------------------------------
# 场景 C：截止及之后送达的回执 -> late 留档，不计入有效进度
# ---------------------------------------------------------------------------

def scenario_late_receipts(db):
    print("场景C 截止及之后送达的回执 -> late 留档，不计入有效进度")
    with Server(db):
        cur = open_round()
        seq = cur["seq"]
        early = cur["requests"][0]
        call("POST", f"/api/requests/{early['request_id']}/receipt", {"success": True})
        deadline = datetime.fromisoformat(cur["deadline_at"])
        wait = (deadline - now()).total_seconds()
        if wait > 0:
            time.sleep(wait + 0.1)  # 停在截止之后
        late_q = cur["requests"][1]
        d = call("POST", f"/api/requests/{late_q['request_id']}/receipt", {"success": False})
        check("刚过截止的回执返回 late=true", d["late"] is True, str(d.get("late")))

        st = state()
        r = next(x for x in st["rounds"] if x["seq"] == seq)
        prog_n, prog_o = r["progress"]["new"], r["progress"]["old"]
        effective = prog_n["received"] + prog_o["received"]
        late_total = prog_n["late"] + prog_o["late"]
        check("有效进度只算截止前 1 笔", effective == 1, f"effective={effective}")
        check("晚到回执留档为 1 笔", late_total == 1, f"late={late_total}")
        check("晚到失败不计入失败统计", prog_n["fail"] + prog_o["fail"] == 0,
              f"fail={prog_n['fail'] + prog_o['fail']}")
        nr = next(q for q in r["requests"] if q["request_id"] == late_q["request_id"])
        check("晚到回执挂在原轮次且标注 late", nr["receipt"]["late"] is True)

        code, payload = call("POST", f"/api/rounds/{r['id']}/confirm", expect_error=True)
        check("过期后确认被拒且落 expired", code == 409 and payload.get("status") == "expired",
              f"{code} {payload}")
        check("档位保持 10%", state()["rollout_pct"] == 10, state()["rollout_pct"])


def scenario_receipt_queued_past_deadline(db):
    print("场景D 截止前送达、排队到截止后才写入的回执 -> 不算晚到、也不改已定结论")
    with Server(db):
        cur = open_round()
        seq = cur["seq"]
        rid = cur["id"]
        q = cur["requests"][0]

        blocker = sqlite3.connect(db, timeout=30, isolation_level=None)
        blocker.execute("PRAGMA journal_mode=WAL")
        blocker.execute("BEGIN IMMEDIATE")
        result = {}

        def do_receipt():
            try:
                result["data"] = call(
                    "POST", f"/api/requests/{q['request_id']}/receipt", {"success": True}
                )
            except BaseException as e:
                result["data"] = ("exc", f"{type(e).__name__}: {e}")

        t = threading.Thread(target=do_receipt)
        t.start()
        time.sleep(0.4)  # 回执在窗口内送达，但排在写锁上
        time.sleep(WINDOW + 0.6)  # 排队跨过截止
        blocker.execute("ROLLBACK")
        blocker.close()
        t.join(timeout=30)

        d = result["data"]
        check("排队跨截止的回执仍写入成功", isinstance(d, dict) and d.get("ok") is True, str(d))
        check("按送达时刻判定，不算晚到", isinstance(d, dict) and d.get("late") is False,
              str(d.get("late") if isinstance(d, dict) else d))

        st = state()
        r = next(x for x in st["rounds"] if x["seq"] == seq)
        nr = next(x for x in r["requests"] if x["request_id"] == q["request_id"])
        check("轮次已按超时关闭", r["status"] == "expired", r["status"])
        check("该回执留档且未标晚到", nr["receipt"] is not None and nr["receipt"]["late"] is False,
              str(nr["receipt"]))
        check("结论由超时决定，档位未推进", st["rollout_pct"] == 10, st["rollout_pct"])


def main():
    tmp = tempfile.mkdtemp(prefix="canary-race-")
    db = os.path.join(tmp, "race.db")
    print(f"db={db}, 窗口={WINDOW}s")
    scenario_confirm_vs_expire(db)
    scenario_confirm_blocked_past_deadline(db)
    scenario_late_receipts(db)
    scenario_receipt_queued_past_deadline(db)
    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
