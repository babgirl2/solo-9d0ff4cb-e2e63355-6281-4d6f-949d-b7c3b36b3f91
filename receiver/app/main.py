"""审计接收端（本地演示用）。

接收“部署完成通知”，按 (env, release_no) 幂等入库，并提供回执查询。
- 相同 (env, release_no) 且内容一致的重试：返回既有回执，不新增记录；
- 相同 (env, release_no) 但内容不同（含前置环境不同）：409 冲突；
- 前置环境门控：result=success 且声明了前置环境时，仅当前置环境同发布号的
  成功回执已入账才放行；前置未入账 → 412 阻断（补齐前置后可重试）；
  前置已入账但结果为失败/回滚 → 412 阻断（不能放行）。
  失败/回滚通知与无前置的旧式通知不参与门控，照常入账；
- 门控判定与入账在同一写事务（BEGIN IMMEDIATE）内完成：并发下以接收端
  已提交顺序为准，不会产生“前置后入账、本环境先入账”的越序成功回执；
- 故障注入（仅演示）：simulate=lose_response（入库后丢响应）/ slow（慢回执）/
  block_delay（阻断答复延迟 1.5s 返回，演示“迟到的阻断答复”场景）。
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
VALID_SIMULATE = {"lose_response", "slow", "block_delay"}
BLOCK_DELAY_SECONDS = 1.5  # 小于发送端默认 3s 超时，保证迟到的阻断答复仍能被收到


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def content_hash(env: str, release_no: str, result: str, predecessor_env: str | None) -> str:
    canonical = json.dumps(
        {
            "env": env,
            "release_no": release_no,
            "result": result,
            "predecessor_env": predecessor_env,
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
                predecessor_env TEXT,
                content_hash TEXT NOT NULL,
                received_at TEXT NOT NULL,
                UNIQUE(env, release_no)
            )
            """
        )
        # 旧库迁移：补前置环境列
        cols = {r[1] for r in conn.execute("PRAGMA table_info(receipts)")}
        if "predecessor_env" not in cols:
            conn.execute("ALTER TABLE receipts ADD COLUMN predecessor_env TEXT")
        # 内容身份升级为四字段格式：重算历史行哈希，保证升级后幂等判定一致
        for r in conn.execute(
            "SELECT id, env, release_no, result, predecessor_env FROM receipts"
        ).fetchall():
            conn.execute(
                "UPDATE receipts SET content_hash=? WHERE id=?",
                (content_hash(r["env"], r["release_no"], r["result"], r["predecessor_env"]), r["id"]),
            )
    finally:
        conn.close()


def row_to_dict(row: sqlite3.Row) -> dict:
    return {k: row[k] for k in row.keys()}


def fetch_dict(conn: sqlite3.Connection, rid: int) -> dict:
    row = conn.execute("SELECT * FROM receipts WHERE id=?", (rid,)).fetchone()
    return row_to_dict(row)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="审计接收端", lifespan=lifespan)


class ReceiptIn(BaseModel):
    env: str
    release_no: str
    result: str
    predecessor_env: str | None = None  # 选填：本环境成功通知的前置环境
    simulate: str | None = None  # lose_response | slow | block_delay


def blocked_response(detail: str, reason: str, predecessor_env: str, simulate: str | None):
    """412 阻断答复（确定性结果，未入账）。block_delay 注入时延迟返回，演示迟到阻断。"""
    if simulate == "block_delay":
        time.sleep(BLOCK_DELAY_SECONDS)
    return JSONResponse(status_code=412, content={
        "detail": detail,
        "blocked": True,
        "reason": reason,
        "predecessor_env": predecessor_env,
    })


@app.get("/api/health")
def health():
    return {"ok": True}


@app.post("/api/receipts")
def create_receipt(body: ReceiptIn):
    env, release_no, result = body.env.strip(), body.release_no.strip(), body.result.strip()
    predecessor_env = (body.predecessor_env or "").strip() or None
    if not env or not release_no or not result:
        return JSONResponse(status_code=400, content={"detail": "env / release_no / result 均不能为空"})
    if len(env) > 64 or len(release_no) > 64 or len(result) > 64:
        return JSONResponse(status_code=400, content={"detail": "字段长度不能超过 64 字符"})
    if predecessor_env is not None:
        if len(predecessor_env) > 64:
            return JSONResponse(status_code=400, content={"detail": "字段长度不能超过 64 字符"})
        if predecessor_env == env:
            return JSONResponse(status_code=400, content={"detail": "前置环境不能指向本环境"})
    if body.simulate is not None and body.simulate not in VALID_SIMULATE:
        return JSONResponse(status_code=400, content={"detail": f"simulate 仅支持：{sorted(VALID_SIMULATE)}"})

    ch = content_hash(env, release_no, result, predecessor_env)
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
                    # 同内容重试：幂等返回既有回执，绝不重复记账
                    out = row_to_dict(row)
                    out["deduplicated"] = True
                    return JSONResponse(status_code=200, content=out)
                return JSONResponse(status_code=409, content={
                    "detail": "相同环境与发布号已存在不同内容（含前置环境）",
                    "existing": row_to_dict(row),
                })
            # —— 前置环境门控：仅“成功”通知需要前置环境已成功 ——
            # 判定与入账在同一写事务内，以已提交顺序为准，不产生越序成功回执。
            if result == "success" and predecessor_env is not None:
                pred = conn.execute(
                    "SELECT * FROM receipts WHERE env=? AND release_no=?",
                    (predecessor_env, release_no),
                ).fetchone()
                if pred is None:
                    conn.execute("COMMIT")  # 未写入任何内容
                    return blocked_response(
                        f"前置环境 {predecessor_env} 的成功回执尚未入账，本环境成功通知被阻断；待前置入账后可重试",
                        "predecessor_missing", predecessor_env, body.simulate,
                    )
                if pred["result"] != "success":
                    conn.execute("COMMIT")
                    return blocked_response(
                        f"前置环境 {predecessor_env} 的部署结果为 {pred['result']}（非成功），本环境成功通知不能放行",
                        "predecessor_failed", predecessor_env, body.simulate,
                    )
            cur = conn.execute(
                """INSERT INTO receipts (env, release_no, result, predecessor_env, content_hash, received_at)
                   VALUES (?,?,?,?,?,?)""",
                (env, release_no, result, predecessor_env, ch, now_iso()),
            )
            rid = cur.lastrowid
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        receipt = fetch_dict(conn, rid)
        # —— 故障注入（仅演示）：记录已提交入库，但调用方拿不到回执 ——
        if body.simulate == "lose_response":
            return JSONResponse(status_code=500, content={"detail": "模拟故障：记录已入库，响应丢失"})
        if body.simulate == "slow":
            time.sleep(6)  # 长于发送端 3s 超时，回执实际已生成
        return JSONResponse(status_code=201, content=receipt)
    except sqlite3.Error as exc:
        return JSONResponse(status_code=500, content={"detail": f"接收端写入失败：{exc}"})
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
            return row_to_dict(row)
        rows = conn.execute("SELECT * FROM receipts ORDER BY id DESC").fetchall()
        return {"items": [row_to_dict(r) for r in rows]}
    finally:
        conn.close()


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))
