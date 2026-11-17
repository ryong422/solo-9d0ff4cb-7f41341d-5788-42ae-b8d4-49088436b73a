"""审计接收端（本地演示用）。

接收“部署完成通知”，按 (env, release_no) 幂等入库，并提供回执查询与版本化更正。

投递规则（保持不变）：
- 相同 (env, release_no) 且内容一致的重试：返回既有回执，不新增记录；
- 相同 (env, release_no) 但内容不同：409 冲突。

更正规则（新增）：
- 原回执（version 1）不可变，永久可查；
- 更正携带 seen_version，只能基于当前版本追加 version+1；
- 同一 seen_version 的同内容更正（含原因）幂等：超时重试只生成一版；
- 竞争的不同更正：BEGIN IMMEDIATE 串行化，仅一项生效，另一项 409；
- 写入失败整体回滚，当前结论与版本保持不变。

故障注入（仅演示）：
- POST /api/receipts：lose_response（入库后丢响应）/ slow（入库后慢响应）/
  delay（入库后延迟 2s 响应，用于测试迟到旧回执）；
- POST /api/receipts/corrections：lose_response（提交后丢响应）/
  fail_write（插入后强制失败并回滚，验证旧结论不变）。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

DB_PATH = os.environ.get("DB_PATH", "/data/receiver.db")
STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
RECEIPT_SIMULATE = {"lose_response", "slow", "delay"}
CORRECTION_SIMULATE = {"lose_response", "fail_write"}
MAX_SHORT = 64
MAX_REASON = 500


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def content_hash(env: str, release_no: str, result: str) -> str:
    canonical = json.dumps(
        {"env": env, "release_no": release_no, "result": result},
        ensure_ascii=False,
        sort_keys=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def correction_identity(env: str, release_no: str, base_version: int, result: str, reason: str) -> str:
    """更正幂等身份：同一所见版本 + 同一新结果 + 同一原因视为同一次更正。"""
    canonical = json.dumps(
        {
            "env": env,
            "release_no": release_no,
            "base_version": base_version,
            "result": result,
            "reason": reason,
        },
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
            CREATE TABLE IF NOT EXISTS receipts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                env TEXT NOT NULL,
                release_no TEXT NOT NULL,
                result TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                received_at TEXT NOT NULL,
                current_version INTEGER NOT NULL DEFAULT 1,
                UNIQUE(env, release_no)
            )
            """
        )
        # 兼容旧库：补 current_version 列
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(receipts)")}
        if "current_version" not in cols:
            conn.execute(
                "ALTER TABLE receipts ADD COLUMN current_version INTEGER NOT NULL DEFAULT 1"
            )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS receipt_versions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                receipt_id INTEGER NOT NULL,
                env TEXT NOT NULL,
                release_no TEXT NOT NULL,
                version INTEGER NOT NULL,
                result TEXT NOT NULL,
                reason TEXT,
                base_version INTEGER NOT NULL,
                correction_hash TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(receipt_id, version),
                UNIQUE(receipt_id, base_version, correction_hash)
            )
            """
        )
        # 兼容旧库：把原回执补成 version 1（原 receipts 行本身不再改写）
        conn.execute(
            """
            INSERT OR IGNORE INTO receipt_versions
                (receipt_id, env, release_no, version, result, reason,
                 base_version, correction_hash, content_hash, created_at)
            SELECT r.id, r.env, r.release_no, 1, r.result, NULL,
                   0, 'original:' || r.content_hash, r.content_hash, r.received_at
            FROM receipts r
            WHERE NOT EXISTS (
                SELECT 1 FROM receipt_versions v
                WHERE v.receipt_id = r.id AND v.version = 1
            )
            """
        )
    finally:
        conn.close()


def row_to_dict(row: sqlite3.Row) -> dict:
    return {k: row[k] for k in row.keys()}


def load_versions(conn: sqlite3.Connection, receipt_id: int) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM receipt_versions WHERE receipt_id=? ORDER BY version",
        (receipt_id,),
    ).fetchall()
    return [row_to_dict(r) for r in rows]


def receipt_state(conn: sqlite3.Connection, row: sqlite3.Row) -> dict:
    """回执完整状态：原回执字段 + 当前结论 + 全部版本（含原回执）。"""
    versions = load_versions(conn, row["id"])
    if versions:
        current = versions[-1]
    else:  # 理论上不可达：init_db 会补齐 v1
        current = {
            "version": 1,
            "result": row["result"],
            "reason": None,
            "content_hash": row["content_hash"],
            "created_at": row["received_at"],
        }
    out = row_to_dict(row)
    out.update(
        {
            "current_version": current["version"],
            "current_result": current["result"],
            "current_reason": current["reason"],
            "current_at": current["created_at"],
            "current_content_hash": current["content_hash"],
            "versions": versions,
        }
    )
    return out


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="审计接收端", lifespan=lifespan)


class ReceiptIn(BaseModel):
    env: str
    release_no: str
    result: str
    simulate: str | None = None  # lose_response | slow | delay


class CorrectionIn(BaseModel):
    env: str
    release_no: str
    result: str
    reason: str
    seen_version: int
    simulate: str | None = None  # lose_response | fail_write


@app.get("/api/health")
def health():
    return {"ok": True}


def _validate_short_fields(env: str, release_no: str, result: str) -> str | None:
    if not env or not release_no or not result:
        return "env / release_no / result 均不能为空"
    if len(env) > MAX_SHORT or len(release_no) > MAX_SHORT or len(result) > MAX_SHORT:
        return f"字段长度不能超过 {MAX_SHORT} 字符"
    return None


def _simulate_receipt_response(simulate: str | None, status: int, body: dict, lost_detail: str):
    """故障注入：数据已提交，仅影响响应是否/何时到达调用方。"""
    if simulate == "lose_response":
        return JSONResponse(status_code=500, content={"detail": f"模拟故障：{lost_detail}"})
    if simulate == "slow":
        time.sleep(6)  # 长于发送端 3s 超时，回执实际已生成
    if simulate == "delay":
        time.sleep(2)  # 延迟但仍在发送端超时内，用于验证迟到的旧回执
    return JSONResponse(status_code=status, content=body)


@app.post("/api/receipts")
def create_receipt(body: ReceiptIn):
    env, release_no, result = body.env.strip(), body.release_no.strip(), body.result.strip()
    error = _validate_short_fields(env, release_no, result)
    if error:
        return JSONResponse(status_code=400, content={"detail": error})
    if body.simulate is not None and body.simulate not in RECEIPT_SIMULATE:
        return JSONResponse(status_code=400, content={"detail": f"simulate 仅支持：{sorted(RECEIPT_SIMULATE)}"})

    ch = content_hash(env, release_no, result)
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT * FROM receipts WHERE env=? AND release_no=?", (env, release_no)
            ).fetchone()
            if row is not None:
                conn.execute("COMMIT")
                if row["content_hash"] == ch:
                    # 同内容重试：幂等返回既有回执，绝不重复记账。
                    # 即使当前已存在更正，也只读不写，绝不用旧内容抹去更正。
                    out = receipt_state(conn, row)
                    out["deduplicated"] = True
                    return _simulate_receipt_response(
                        body.simulate, 200, out, "记录已存在，响应丢失"
                    )
                return JSONResponse(status_code=409, content={
                    "detail": "相同环境与发布号已存在不同内容",
                    "existing": receipt_state(conn, row),
                })

            received_at = now_iso()
            cur = conn.execute(
                """INSERT INTO receipts
                   (env, release_no, result, content_hash, received_at, current_version)
                   VALUES (?,?,?,?,?,1)""",
                (env, release_no, result, ch, received_at),
            )
            rid = cur.lastrowid
            conn.execute(
                """INSERT INTO receipt_versions
                   (receipt_id, env, release_no, version, result, reason,
                    base_version, correction_hash, content_hash, created_at)
                   VALUES (?,?,?,1,?,NULL,0,?,?,?)""",
                (rid, env, release_no, result, f"original:{ch}", ch, received_at),
            )
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

        row = conn.execute("SELECT * FROM receipts WHERE id=?", (rid,)).fetchone()
        receipt = receipt_state(conn, row)
        # —— 故障注入（仅演示）：记录已提交入库，但调用方拿到的回执可能缺失/迟到 ——
        return _simulate_receipt_response(body.simulate, 201, receipt, "记录已入库，响应丢失")
    except sqlite3.Error as exc:
        return JSONResponse(status_code=500, content={"detail": f"接收端写入失败：{exc}"})
    finally:
        conn.close()


@app.post("/api/receipts/corrections")
def correct_receipt(body: CorrectionIn):
    """按 (env, release_no) 追加更正版本；原回执永不改写。"""
    env = body.env.strip()
    release_no = body.release_no.strip()
    result = body.result.strip()
    reason = body.reason.strip()
    error = _validate_short_fields(env, release_no, result)
    if error:
        return JSONResponse(status_code=400, content={"detail": error})
    if not reason:
        return JSONResponse(status_code=400, content={"detail": "更正原因不能为空"})
    if len(reason) > MAX_REASON:
        return JSONResponse(status_code=400, content={"detail": f"更正原因不能超过 {MAX_REASON} 字符"})
    if body.seen_version < 1:
        return JSONResponse(status_code=400, content={"detail": "seen_version 必须 >= 1"})
    if body.simulate is not None and body.simulate not in CORRECTION_SIMULATE:
        return JSONResponse(status_code=400, content={"detail": f"simulate 仅支持：{sorted(CORRECTION_SIMULATE)}"})

    identity = correction_identity(env, release_no, body.seen_version, result, reason)
    conn = connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT * FROM receipts WHERE env=? AND release_no=?", (env, release_no)
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return JSONResponse(status_code=404, content={"detail": "无此回执，无法更正"})

            current_version = row["current_version"]

            # 同一所见版本 + 同内容更正已生效：超时/重试只返回既有版本，不再追加。
            prior = conn.execute(
                """SELECT * FROM receipt_versions
                   WHERE receipt_id=? AND base_version=? AND correction_hash=?""",
                (row["id"], body.seen_version, identity),
            ).fetchone()
            if prior is not None:
                conn.execute("COMMIT")
                out = receipt_state(conn, row)
                out["deduplicated"] = True
                out["correction_version"] = prior["version"]
                return JSONResponse(status_code=200, content=out)

            if body.seen_version != current_version:
                # 竞争失败 / 所见版本过期：不改任何数据，返回当前结论
                conn.execute("COMMIT")
                return JSONResponse(status_code=409, content={
                    "detail": (
                        f"所见版本 v{body.seen_version} 已过期，"
                        f"当前版本为 v{current_version}，请核对后重新提交"
                    ),
                    "current_version": current_version,
                    "current_result": receipt_state(conn, row)["current_result"],
                    "existing": receipt_state(conn, row),
                })

            new_version = current_version + 1
            created_at = now_iso()
            conn.execute(
                """INSERT INTO receipt_versions
                   (receipt_id, env, release_no, version, result, reason,
                    base_version, correction_hash, content_hash, created_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (row["id"], env, release_no, new_version, result, reason,
                 body.seen_version, identity, content_hash(env, release_no, result), created_at),
            )
            cur = conn.execute(
                "UPDATE receipts SET current_version=? WHERE id=? AND current_version=?",
                (new_version, row["id"], current_version),
            )
            if cur.rowcount != 1:  # 防御：事务内不应发生
                raise sqlite3.OperationalError("当前版本已被并发修改")
            if body.simulate == "fail_write":
                raise sqlite3.OperationalError("模拟写入失败：更正事务回滚")
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

        row = conn.execute("SELECT * FROM receipts WHERE id=?", (row["id"],)).fetchone()
        state = receipt_state(conn, row)
        if body.simulate == "lose_response":
            return JSONResponse(status_code=500, content={
                "detail": "模拟故障：更正已提交，响应丢失",
                "current_version": state["current_version"],
            })
        return JSONResponse(status_code=201, content=state)
    except sqlite3.Error as exc:
        return JSONResponse(status_code=500, content={"detail": f"接收端更正写入失败：{exc}"})
    finally:
        conn.close()


@app.get("/api/receipts")
def list_or_get_receipts(env: str | None = None, release_no: str | None = None):
    conn = connect()
    try:
        if env is not None or release_no is not None:
            if not env or not release_no:
                return JSONResponse(status_code=400, content={"detail": "env 与 release_no 须同时提供"})
            row = conn.execute(
                "SELECT * FROM receipts WHERE env=? AND release_no=?", (env, release_no)
            ).fetchone()
            if row is None:
                return JSONResponse(status_code=404, content={"detail": "无此记录"})
            return receipt_state(conn, row)
        rows = conn.execute("SELECT * FROM receipts ORDER BY id DESC").fetchall()
        return {"items": [receipt_state(conn, r) for r in rows]}
    finally:
        conn.close()


@app.get("/api/receipts/{receipt_id}/versions")
def list_receipt_versions(receipt_id: int):
    conn = connect()
    try:
        row = conn.execute("SELECT * FROM receipts WHERE id=?", (receipt_id,)).fetchone()
        if row is None:
            return JSONResponse(status_code=404, content={"detail": "无此记录"})
        return {
            "receipt_id": receipt_id,
            "current_version": row["current_version"],
            "versions": load_versions(conn, receipt_id),
        }
    finally:
        conn.close()


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
