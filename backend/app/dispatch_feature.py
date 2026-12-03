"""Durable handoff queue, 关联协议 v2。

v1 调度投递只携带一段 reference 编号，消费端无法核验实际运单。v2 在同一受理编号上
叠加三层身份：

* 原编号（reference）：旧客户端的重投、确认入口保持不变；
* 运单身份（waybill_no）：投递与实际货单绑定，错绑运单一律拒绝；
* 可签收的交接动作（handoff_action + /handoff）：持旧租约或新绑定凭证均可向收货方
  交接，交接后生成可查询的交接回执。

切换窗口内旧领取（claim 租约）与新绑定（bindings）可以同时存在；bindings 对每个投递
至多一行，保证同一任务在新旧入口只有一个可执行身份。所有结构迁移与状态迁移都是
幂等的，进程重启或迁移中断后可重复执行，已送达任务不会重新派发。
"""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel, Field, field_validator

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

LEASE_SECONDS = 60
PROTOCOL_VERSION = "v2"
DEFAULT_HANDOFF_ACTION = "签收交接"


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    # v2 可选字段：旧客户端不传时按 v1 协议处理。
    waybill_no: str | None = Field(default=None, max_length=100)
    handoff_action: str = Field(default=DEFAULT_HANDOFF_ACTION, min_length=1, max_length=100)

    @field_validator("waybill_no")
    @classmethod
    def _normalize_waybill(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        return value or None


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    # 旧客户端不传：按队列顺序领取；v2 客户端可指定运单定向领取同一任务。
    waybill_no: str | None = Field(default=None, max_length=100)

    @field_validator("waybill_no")
    @classmethod
    def _normalize_waybill(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        return value or None


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class BindingRequest(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    waybill_no: str = Field(min_length=1, max_length=100, pattern=r"\S")
    handoff_action: str = Field(default=DEFAULT_HANDOFF_ACTION, min_length=1, max_length=100)


class HandoffRequest(BaseModel):
    receiver: str = Field(default="收货方", min_length=1, max_length=100, pattern=r"\S")


# ── 数据库与幂等结构迁移 ──────────────────────────────────────────────

_NEW_COLUMNS = [
    ("waybill_no", "waybill_no TEXT"),
    ("handoff_action", "handoff_action TEXT"),
    ("bind_version", "bind_version TEXT"),
    ("migrated_at", "migrated_at REAL"),
    ("accepted_at", "accepted_at REAL"),
    ("accepted_by", "accepted_by TEXT"),
]


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            existing = {row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")}
            for column, ddl in _NEW_COLUMNS:
                if column not in existing:
                    conn.execute(f"ALTER TABLE deliveries ADD COLUMN {ddl}")
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_deliveries_waybill "
                "ON deliveries(waybill_no) WHERE waybill_no IS NOT NULL"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS bindings ("
                "id INTEGER PRIMARY KEY, delivery_id INTEGER NOT NULL UNIQUE, "
                "waybill_no TEXT NOT NULL, worker TEXT NOT NULL, bind_token TEXT NOT NULL, "
                "handoff_action TEXT NOT NULL, created_at REAL NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS handoff_receipts ("
                "id INTEGER PRIMARY KEY, delivery_id INTEGER NOT NULL, reference TEXT NOT NULL, "
                "waybill_no TEXT NOT NULL, worker TEXT, receiver TEXT NOT NULL, "
                "code TEXT NOT NULL UNIQUE, received_at REAL NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS migration_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


# ── 凭证与状态组装 ────────────────────────────────────────────────────

def _state(row: sqlite3.Row) -> str:
    if row["done"]:
        return "已完成"
    if (row["expires"] or 0) > time.time():
        return "执行中"
    return "待领取"


def _binding_view(row: sqlite3.Row | None) -> dict | None:
    if row is None:
        return None
    return {
        "worker": row["worker"],
        "waybill_no": row["waybill_no"],
        "bind_token": row["bind_token"],
        "handoff_action": row["handoff_action"],
        "created_at": row["created_at"],
    }


def _receipt_view(row: sqlite3.Row | None) -> dict | None:
    if row is None:
        return None
    return {
        "id": row["id"],
        "delivery_id": row["delivery_id"],
        "reference": row["reference"],
        "waybill_no": row["waybill_no"],
        "worker": row["worker"],
        "receiver": row["receiver"],
        "code": row["code"],
        "received_at": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(row["received_at"])),
    }


def _credential(conn: sqlite3.Connection, row: sqlite3.Row) -> dict:
    """调度关联凭证 v2：同时表达原编号、运单身份和交接动作。"""
    binding = conn.execute(
        "SELECT * FROM bindings WHERE delivery_id=?", (row["id"],)
    ).fetchone()
    receipt = conn.execute(
        "SELECT * FROM handoff_receipts WHERE delivery_id=? ORDER BY id DESC LIMIT 1",
        (row["id"],),
    ).fetchone()
    return {
        "id": row["id"],
        "reference": row["reference"],
        "message": row["message"],
        "state": _state(row),
        "worker": row["worker"],
        "waybill_no": row["waybill_no"],
        "handoff_action": row["handoff_action"],
        "bind_version": row["bind_version"],
        "binding": _binding_view(binding),
        "handoff": _receipt_view(receipt),
    }


def _token_allows_handoff(
    row: sqlite3.Row, binding: sqlite3.Row | None, token: str, now: float
) -> bool:
    """新旧两种入口的凭证都可发起交接，但必须是该任务自己的有效凭证。"""
    if binding is not None and binding["bind_token"] == token:
        return True
    if row["token"] and row["token"] == token and (row["done"] or row["expires"] > now):
        return True
    return False


def _bearer_token(authorization: str | None) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "缺少 Bearer 交接凭证")
    token = authorization[len("Bearer "):].strip()
    if not token:
        raise HTTPException(401, "缺少 Bearer 交接凭证")
    return token


# ── 投递（兼容 v1 重投，支持 v2 运单关联）──────────────────────────────

@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        if item.waybill_no is not None:
            other = conn.execute(
                "SELECT id FROM deliveries WHERE waybill_no=? AND id<>?",
                (item.waybill_no, row["id"]),
            ).fetchone()
            if other is not None:
                raise HTTPException(409, "该运单已绑定其他投递，不能重复关联")
            if row["waybill_no"] is not None and row["waybill_no"] != item.waybill_no:
                raise HTTPException(409, "该投递已绑定另一运单，不能改绑")
            conn.execute(
                "UPDATE deliveries SET waybill_no=?, handoff_action=?, bind_version=? "
                "WHERE id=?",
                (item.waybill_no, item.handoff_action, PROTOCOL_VERSION, row["id"]),
            )
            row = conn.execute(
                "SELECT * FROM deliveries WHERE id=?", (row["id"],)
            ).fetchone()
        return _credential(conn, row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        rows = conn.execute("SELECT * FROM deliveries ORDER BY id DESC LIMIT 100").fetchall()
        return [_credential(conn, row) for row in rows]


@router.get("/jobs/reference/{reference}")
def find_by_reference(reference: str):
    """旧客户端按原 reference 重投/确认前，找回同一受理编号与关联凭证。"""
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (reference,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "该编号没有对应投递")
        return _credential(conn, row)


# ── 旧入口：领取与确认（行为保持 v1 不变，另支持运单定向领取）──────────

@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        if item.waybill_no is not None:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE waybill_no=? AND done=0",
                (item.waybill_no,),
            ).fetchone()
            if row is None:
                raise HTTPException(409, "该运单没有待执行的投递")
            if row["expires"] and row["expires"] > now:
                if row["worker"] == item.worker:
                    return {"id": row["id"], "token": row["token"], "expires": row["expires"]}
                raise HTTPException(409, "该运单任务已被领取且租约仍有效")
        else:
            row = conn.execute(
                "SELECT id FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
                (now,),
            ).fetchone()
            if row is None:
                raise HTTPException(409, "暂时没有可领取的投递")
            row = conn.execute("SELECT * FROM deliveries WHERE id=?", (row["id"],)).fetchone()
        token = uuid4().hex
        expires = now + LEASE_SECONDS
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, expires, row["id"]),
        )
        return {"id": row["id"], "token": token, "expires": expires}


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        binding = conn.execute(
            "SELECT * FROM bindings WHERE delivery_id=?", (job_id,)
        ).fetchone()
        if not _token_allows_handoff(row, binding, receipt.token, time.time()):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        if row["done"]:
            return {"id": job_id, "state": "已完成"}
        conn.execute(
            "UPDATE deliveries SET done=1, accepted_at=? WHERE id=?",
            (time.time(), job_id),
        )
        return {"id": job_id, "state": "已完成"}


# ── 新入口：运单绑定（单一可执行身份）与签收交接 ──────────────────────

@router.post("/jobs/{job_id}/bindings", status_code=201)
def bind(job_id: int, item: BindingRequest):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        waybill_no = item.waybill_no.strip()
        if row["waybill_no"] is None:
            other = conn.execute(
                "SELECT id FROM deliveries WHERE waybill_no=? AND id<>?",
                (waybill_no, job_id),
            ).fetchone()
            if other is not None:
                raise HTTPException(409, "该运单已绑定其他投递，不能重复关联")
            conn.execute(
                "UPDATE deliveries SET waybill_no=?, handoff_action=?, bind_version=? WHERE id=?",
                (waybill_no, item.handoff_action, PROTOCOL_VERSION, job_id),
            )
        elif row["waybill_no"] != waybill_no:
            # 绑定错运单：直接拒绝，不产生绑定，更不会获得签收资格。
            raise HTTPException(409, "运单与调度关联凭证不一致，绑定被拒绝")
        existing = conn.execute(
            "SELECT * FROM bindings WHERE delivery_id=?", (job_id,)
        ).fetchone()
        if existing is not None:
            if existing["worker"] == item.worker:
                # 同一员工重复绑定：幂等返回同一个可执行身份。
                row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
                return _credential(conn, row)
            raise HTTPException(409, f"该任务已有可执行身份，绑定人：{existing['worker']}")
        bind_token = uuid4().hex
        conn.execute(
            "INSERT INTO bindings(delivery_id,waybill_no,worker,bind_token,handoff_action,created_at)"
            " VALUES (?,?,?,?,?,?)",
            (job_id, waybill_no, item.worker, bind_token, item.handoff_action, time.time()),
        )
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        return _credential(conn, row)


@router.get("/jobs/{job_id}/bindings")
def get_binding(job_id: int):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        binding = conn.execute(
            "SELECT * FROM bindings WHERE delivery_id=?", (job_id,)
        ).fetchone()
        return {"id": job_id, "binding": _binding_view(binding)}


@router.post("/jobs/{job_id}/handoff")
def handoff(job_id: int, item: HandoffRequest, authorization: str | None = Header(default=None)):
    """收货方签收交接：核验调度关联凭证上的实际货单，返回交接回执。"""
    token = _bearer_token(authorization)
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["waybill_no"] is None:
            raise HTTPException(409, "调度关联凭证缺少运单身份，不能向收货方交接")
        binding = conn.execute(
            "SELECT * FROM bindings WHERE delivery_id=?", (job_id,)
        ).fetchone()
        if not _token_allows_handoff(row, binding, token, time.time()):
            raise HTTPException(401, "交接凭证无效或租约已失效")
        existing = conn.execute(
            "SELECT * FROM handoff_receipts WHERE delivery_id=? ORDER BY id DESC LIMIT 1",
            (job_id,),
        ).fetchone()
        if row["done"]:
            # 已交接：无论新旧入口都返回同一张回执，绝不重复签收。
            if existing is None:
                raise HTTPException(409, "任务已完成，缺少交接回执")
            return _receipt_view(existing)
        now = time.time()
        receipt_id = (
            conn.execute("SELECT COALESCE(MAX(id),0)+1 AS next_id FROM handoff_receipts")
            .fetchone()["next_id"]
        )
        code = f"HND-{receipt_id:04d}"
        worker = binding["worker"] if binding is not None else row["worker"]
        conn.execute(
            "INSERT INTO handoff_receipts(delivery_id,reference,waybill_no,worker,receiver,code,received_at)"
            " VALUES (?,?,?,?,?,?,?)",
            (job_id, row["reference"], row["waybill_no"], worker, item.receiver, code, now),
        )
        conn.execute(
            "UPDATE deliveries SET done=1, accepted_at=?, accepted_by=? WHERE id=?",
            (now, item.receiver, job_id),
        )
        receipt = conn.execute(
            "SELECT * FROM handoff_receipts WHERE code=?", (code,)
        ).fetchone()
        return _receipt_view(receipt)


@router.get("/jobs/{job_id}/handoff")
def get_handoff(job_id: int):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        receipt = conn.execute(
            "SELECT * FROM handoff_receipts WHERE delivery_id=? ORDER BY id DESC LIMIT 1",
            (job_id,),
        ).fetchone()
        if receipt is None:
            raise HTTPException(404, "该投递还没有交接回执")
        return _receipt_view(receipt)


@router.get("/handoffs")
def list_handoffs(waybill_no: str | None = None, reference: str | None = None):
    """新版调度按运单/原编号查询完成交接的那票。"""
    with database() as conn:
        sql = "SELECT * FROM handoff_receipts WHERE 1=1"
        params: list = []
        if waybill_no is not None:
            sql += " AND waybill_no=?"
            params.append(waybill_no.strip())
        if reference is not None:
            sql += " AND reference=?"
            params.append(reference.strip())
        sql += " ORDER BY id DESC LIMIT 100"
        return [_receipt_view(row) for row in conn.execute(sql, params).fetchall()]


# ── 协议迁移：可中断、可重启、幂等 ────────────────────────────────────

@router.post("/migrate")
def migrate():
    with database() as conn:
        now = time.time()
        migrated = conn.execute(
            "UPDATE deliveries SET bind_version='v1', "
            "handoff_action=COALESCE(handoff_action, ?), migrated_at=COALESCE(migrated_at, ?) "
            "WHERE bind_version IS NULL",
            (DEFAULT_HANDOFF_ACTION, now),
        ).rowcount
        conn.execute(
            "INSERT INTO migration_meta(key,value) VALUES('protocol_version',?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (PROTOCOL_VERSION,),
        )
        conn.execute(
            "INSERT INTO migration_meta(key,value) VALUES('migrated_at',?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(now),),
        )
        totals = conn.execute(
            "SELECT COUNT(*) AS total, "
            "SUM(CASE WHEN done=1 THEN 1 ELSE 0 END) AS done, "
            "SUM(CASE WHEN done=0 AND COALESCE(expires,0)>? THEN 1 ELSE 0 END) AS claimed, "
            "SUM(CASE WHEN done=0 AND COALESCE(expires,0)<=? THEN 1 ELSE 0 END) AS waiting "
            "FROM deliveries",
            (now, now),
        ).fetchone()
        return {
            "protocol_version": PROTOCOL_VERSION,
            "newly_migrated": migrated,
            "total_deliveries": totals["total"],
            "claimed": totals["claimed"] or 0,
            "waiting": totals["waiting"] or 0,
            "done": totals["done"] or 0,
        }


@router.get("/protocol")
def protocol():
    with database() as conn:
        meta = {row["key"]: row["value"] for row in conn.execute("SELECT * FROM migration_meta")}
        total = conn.execute("SELECT COUNT(*) AS n FROM deliveries").fetchone()["n"]
        return {
            "protocol_version": meta.get("protocol_version", "v1"),
            "migrated_at": meta.get("migrated_at"),
            "total_deliveries": total,
        }
