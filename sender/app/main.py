"""发布值班发送端。

职责：登记“部署完成通知”，调用审计接收端接口，并仅凭接收端回执确认送达。
原则：
- 发送前先把“已发出、结果未知（待核）”落库，进程崩溃也不会丢失该事实；
- 只有拿到接收端内容一致的回执才置为“已确认”，绝不虚报成功；
- 丢回执 / 接收端不可达 / 发送端重启后，均可凭接收端回执核对补账；
- 接收端可对已入账回执追加更正版本：本端核对时显示最新结果与版本；
- 版本单调：已核实到 vN 后，迟到的旧响应/旧回执/超时绝不把结论倒退；
- 接收端失联时只记录“核对待定”，保留上次核实结果与版本。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

DB_PATH = os.environ.get("DB_PATH", "/data/sender.db")
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://localhost:8001").rstrip("/")
HTTP_TIMEOUT = float(os.environ.get("HTTP_TIMEOUT", "3"))
STARTUP_RECONCILE = os.environ.get("STARTUP_RECONCILE", "1") == "1"
STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

STATUS_PENDING = "PENDING"        # 待发送：已登记，尚未发送或已确认对方未记账
STATUS_UNCERTAIN = "UNCERTAIN"    # 待核：已发出但回执缺失/对方不可达，是否送达未知
STATUS_ACKED = "ACKED"            # 已确认：收到接收端回执；结论以 verified_* 为准
STATUS_CONFLICT = "CONFLICT"      # 冲突：同环境同发布号在接收端已存在不同内容

VALID_SIMULATE = {"lose_response", "slow", "delay"}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def content_hash(env: str, release_no: str, result: str) -> str:
    canonical = json.dumps(
        {"env": env, "release_no": release_no, "result": result},
        ensure_ascii=False,
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, isolation_level=None, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    conn = connect()
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                env TEXT NOT NULL,
                release_no TEXT NOT NULL,
                result TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                status TEXT NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                receipt_id INTEGER,
                receipt_at TEXT,
                last_error TEXT,
                verified_version INTEGER NOT NULL DEFAULT 0,
                verified_result TEXT,
                verified_at TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(env, release_no)
            )
            """
        )
        # 兼容旧库：补齐版本核对列，并把既有已确认记录视作 v1
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(notifications)")}
        for col, ddl in (
            ("verified_version", "ALTER TABLE notifications ADD COLUMN verified_version INTEGER NOT NULL DEFAULT 0"),
            ("verified_result", "ALTER TABLE notifications ADD COLUMN verified_result TEXT"),
            ("verified_at", "ALTER TABLE notifications ADD COLUMN verified_at TEXT"),
        ):
            if col not in cols:
                conn.execute(ddl)
        conn.execute(
            """UPDATE notifications
               SET verified_version=1, verified_result=result, verified_at=updated_at
               WHERE status=? AND verified_version=0""",
            (STATUS_ACKED,),
        )
    finally:
        conn.close()


def row_to_dict(row: sqlite3.Row) -> dict:
    return {k: row[k] for k in row.keys()}


def serialize(row: sqlite3.Row) -> dict:
    """对外输出：latest_result / latest_version 为最近一次核实的接收端结论。"""
    out = row_to_dict(row)
    out["latest_result"] = row["verified_result"] or row["result"]
    out["latest_version"] = row["verified_version"] or None
    return out


def fetch_dict(conn: sqlite3.Connection, nid: int) -> dict:
    row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
    return serialize(row)


def set_fields(conn: sqlite3.Connection, nid: int, **fields) -> None:
    cols = ", ".join(f"{k}=?" for k in fields)
    conn.execute(
        f"UPDATE notifications SET {cols}, updated_at=? WHERE id=?",
        (*fields.values(), now_iso(), nid),
    )


# ---------------- 接收端回执解析 ----------------

def parse_receipt_state(state: dict, local_hash: str) -> tuple[int, str, bool]:
    """返回 (当前版本, 当前结果, 本端原始内容是否仍在 v1 留存)。

    接收端回执携带 versions；v1 即原回执，永不被改写。
    """
    version = state.get("current_version")
    if not isinstance(version, int) or version < 1:
        version = 1
    result = state.get("current_result") or state.get("result") or ""
    versions = state.get("versions") or []
    v1 = next((v for v in versions if v.get("version") == 1), None)
    if v1 is not None:
        original_retained = v1.get("content_hash") == local_hash
    else:
        # 兼容不含 versions 的旧回执：其 content_hash 即原始内容
        original_retained = state.get("content_hash") == local_hash
    return version, result, original_retained


def apply_receipt(conn: sqlite3.Connection, nid: int, state: dict) -> dict:
    """把接收端状态并入本端；版本只增不减，绝不倒退已核实结论。

    版本比较与写入在同一 IMMEDIATE 事务内完成，避免两个并发核对
    一先一后写入时，较旧的 vN 覆盖较新的 vN+1。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
        version, result, original_retained = parse_receipt_state(state, row["content_hash"])

        if not original_retained:
            # 接收端同键登记的是别的原始内容：真实冲突（更正只能在原回执上追加）
            if version >= row["verified_version"] and row["status"] != STATUS_ACKED:
                set_fields(conn, nid, status=STATUS_CONFLICT,
                           last_error="接收端已存在同环境同发布号的不同内容")
            conn.execute("COMMIT")
            return fetch_dict(conn, nid)

        if version < row["verified_version"]:
            # 迟到的旧回执：不得覆盖已核实的新版本结论
            conn.execute("COMMIT")
            out = fetch_dict(conn, nid)
            out["note"] = (
                f"忽略迟到的旧回执 v{version}；本端已核实 v{row['verified_version']}"
            )
            return out

        set_fields(
            conn, nid,
            status=STATUS_ACKED,
            last_error=None,
            receipt_id=state.get("id", row["receipt_id"]),
            receipt_at=state.get("received_at", row["receipt_at"]),
            verified_version=version,
            verified_result=result,
            verified_at=now_iso(),
        )
        conn.execute("COMMIT")
        return fetch_dict(conn, nid)
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise


def mark_uncertain(conn: sqlite3.Connection, nid: int, error: str, base_version: int) -> dict:
    """超时/不可达：仅当期间没有核实到更新版本时才回落待核。"""
    conn.execute(
        """UPDATE notifications SET status=?, last_error=?, updated_at=?
           WHERE id=? AND status!=? AND verified_version<=?""",
        (STATUS_UNCERTAIN, error, now_iso(), nid, STATUS_ACKED, base_version),
    )
    return fetch_dict(conn, nid)


# ---------------- 核心动作 ----------------

def do_send(nid: int, simulate: str | None = None) -> tuple[int, dict]:
    """发送（或重发）一条通知。只有拿到接收端内容一致的回执才置为已确认。"""
    conn = connect()
    try:
        row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
        if row is None:
            return 404, {"detail": "通知不存在"}
        if row["status"] == STATUS_ACKED:
            out = serialize(row)
            out["note"] = "已确认，无需重复发送"
            return 200, out

        # 记录发送前已核实的版本：用于识别发送期间是否已有更新的核实结论
        base_version = row["verified_version"]

        # 1) 先把“已发出、结果未知”落库：即使此刻进程崩溃，
        #    重启后也知道必须核对，而不是误以为未发或误报成功。
        conn.execute("BEGIN IMMEDIATE")
        try:
            cur = conn.execute(
                """UPDATE notifications SET status=?, attempt_count=attempt_count+1, updated_at=?
                   WHERE id=? AND status!=? AND verified_version=?""",
                (STATUS_UNCERTAIN, now_iso(), nid, STATUS_ACKED, base_version),
            )
            if cur.rowcount != 1:
                # 期间已被并发核实/更新：不发旧内容，避免把结论拉回待核
                conn.execute("COMMIT")
                out = fetch_dict(conn, nid)
                out["note"] = "状态已被并发核实更新，已跳过本次发送"
                return 200, out
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

        # 2) 调用接收端
        payload = {"env": row["env"], "release_no": row["release_no"], "result": row["result"]}
        if simulate:
            payload["simulate"] = simulate
        try:
            resp = httpx.post(f"{RECEIVER_URL}/api/receipts", json=payload, timeout=HTTP_TIMEOUT)
        except httpx.HTTPError as exc:
            return 200, mark_uncertain(
                conn, nid,
                f"接收端不可达或回执丢失（{exc.__class__.__name__}）",
                base_version,
            )

        # 3) 只有接收端 2xx 回执且原内容仍在 v1 留存才算送达；
        #    若接收端已有更正，则显示其最新结果与版本，但绝不倒退版本。
        if resp.status_code in (200, 201):
            try:
                state = resp.json()
            except ValueError:
                return 200, mark_uncertain(conn, nid, "回执无法解析，状态待核", base_version)
            return 200, apply_receipt(conn, nid, state)
        if resp.status_code == 409:
            detail = resp.json().get("detail", "接收端已存在不同内容")
            row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
            if row["status"] != STATUS_ACKED:
                set_fields(conn, nid, status=STATUS_CONFLICT, last_error=detail)
            return 200, fetch_dict(conn, nid)

        return 200, mark_uncertain(
            conn, nid, f"接收端返回 {resp.status_code}，回执缺失", base_version
        )
    finally:
        conn.close()


def do_reconcile(nid: int) -> tuple[int, dict]:
    """凭接收端回执核对一条通知的真实状态（含最新更正结果与版本）。"""
    conn = connect()
    try:
        row = conn.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
        if row is None:
            return 404, {"detail": "通知不存在"}
        try:
            resp = httpx.get(
                f"{RECEIVER_URL}/api/receipts",
                params={"env": row["env"], "release_no": row["release_no"]},
                timeout=HTTP_TIMEOUT,
            )
        except httpx.HTTPError:
            # 接收端暂不可查：保持现状（已确认仍是已确认，待核仍为待核），
            # 上次核实的结果与版本原样保留，绝不虚报成功或倒退结论。
            set_fields(conn, nid, last_error="核对待定：接收端暂不可达")
            out = fetch_dict(conn, nid)
            out["note"] = "接收端暂不可达，保留上次核实结果"
            return 200, out

        if resp.status_code == 404:
            # 接收端明确无此记录：未送达，可安全重发（已确认记录不倒退）
            if row["status"] == STATUS_UNCERTAIN:
                set_fields(conn, nid, status=STATUS_PENDING, last_error=None)
            out = fetch_dict(conn, nid)
            out["note"] = "接收端无此记录，可安全重发"
            return 200, out
        if resp.status_code == 200:
            return 200, apply_receipt(conn, nid, resp.json())

        set_fields(conn, nid, last_error=f"核对失败：接收端返回 {resp.status_code}")
        return 200, fetch_dict(conn, nid)
    finally:
        conn.close()


def reconcile_all_open() -> int:
    """核对所有已确认/未结案记录；已确认记录也要核对，以发现接收端更正。"""
    conn = connect()
    try:
        rows = conn.execute(
            "SELECT id FROM notifications WHERE status IN (?, ?, ?)",
            (STATUS_UNCERTAIN, STATUS_PENDING, STATUS_ACKED),
        ).fetchall()
    finally:
        conn.close()
    for r in rows:
        do_reconcile(r["id"])
    return len(rows)


def _startup_reconcile() -> None:
    """发送端重启后主动核对：只凭接收端回执定案，并同步最新更正版本。"""
    time.sleep(2)  # 等待接收端就绪
    try:
        n = reconcile_all_open()
        print(f"[startup] 重启核对完成，共处理 {n} 条记录", flush=True)
    except Exception as exc:  # noqa: BLE001 - 启动核对失败不致命，可稍后手动核对
        print(f"[startup] 重启核对失败（可稍后手动核对）: {exc}", flush=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    if STARTUP_RECONCILE:
        threading.Thread(target=_startup_reconcile, daemon=True).start()
    yield


app = FastAPI(title="发布值班发送端", lifespan=lifespan)


class NotificationIn(BaseModel):
    env: str
    release_no: str
    result: str


@app.get("/api/health")
def health():
    return {"ok": True}


@app.post("/api/notifications")
def create_notification(body: NotificationIn):
    """登记通知。同 (env, release_no) 同内容幂等去重，内容不同报 409 冲突。"""
    env, release_no, result = body.env.strip(), body.release_no.strip(), body.result.strip()
    if not env or not release_no or not result:
        return JSONResponse(status_code=400, content={"detail": "env / release_no / result 均不能为空"})
    if len(env) > 64 or len(release_no) > 64 or len(result) > 64:
        return JSONResponse(status_code=400, content={"detail": "字段长度不能超过 64 字符"})

    ch = content_hash(env, release_no, result)
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT * FROM notifications WHERE env=? AND release_no=?", (env, release_no)
            ).fetchone()
            if row is not None:
                conn.execute("COMMIT")
                if row["content_hash"] == ch:
                    out = serialize(row)
                    out["deduplicated"] = True
                    return JSONResponse(status_code=200, content=out)
                return JSONResponse(status_code=409, content={
                    "detail": "相同环境与发布号已存在不同内容",
                    "existing": serialize(row),
                })
            now = now_iso()
            cur = conn.execute(
                """INSERT INTO notifications
                   (env, release_no, result, content_hash, status, attempt_count,
                    verified_version, created_at, updated_at)
                   VALUES (?,?,?,?,?,0,0,?,?)""",
                (env, release_no, result, ch, STATUS_PENDING, now, now),
            )
            nid = cur.lastrowid
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        return JSONResponse(status_code=201, content=fetch_dict(conn, nid))
    except sqlite3.Error as exc:
        return JSONResponse(status_code=500, content={"detail": f"本地写入失败：{exc}"})
    finally:
        conn.close()


@app.get("/api/notifications")
def list_notifications():
    conn = connect()
    try:
        rows = conn.execute("SELECT * FROM notifications ORDER BY id DESC").fetchall()
        return {"items": [serialize(r) for r in rows]}
    finally:
        conn.close()


@app.post("/api/notifications/{nid}/send")
def send_notification(nid: int, simulate: str | None = Query(default=None)):
    if simulate is not None and simulate not in VALID_SIMULATE:
        return JSONResponse(status_code=400, content={"detail": f"simulate 仅支持：{sorted(VALID_SIMULATE)}"})
    code, payload = do_send(nid, simulate)
    return JSONResponse(status_code=code, content=payload)


@app.post("/api/notifications/{nid}/reconcile")
def reconcile_notification(nid: int):
    code, payload = do_reconcile(nid)
    return JSONResponse(status_code=code, content=payload)


@app.post("/api/reconcile-all")
def reconcile_all_endpoint():
    n = reconcile_all_open()
    return {"reconciled": n}


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
