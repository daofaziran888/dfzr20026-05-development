"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction."""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.dispatch_quota import (
    blocked_detail,
    claim_quota_fields,
    consume_receipt,
    eligibility_payload,
    ensure_quota_tables,
    find_receipt,
    issue_receipt,
    limit_state,
    normalize_business_date,
    record_allocation,
    requested_business_date,
    requested_receipt_value,
    requested_task_value,
    requested_worker,
    target_allows,
    usage_snapshot,
    wait_budget,
)

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    target_endpoint: str | None = Field(default=None, description="目标接收端；留空任意端可领")
    target_endpoints: list[str] | None = Field(default=None, description="可执行接收端列表")


class Lease(BaseModel):
    worker: str = Field(default="", max_length=100, description="领取端名称")
    worker_id: str = Field(default="", max_length=100, description="领取端标识")
    endpoint: str | None = Field(default=None, max_length=100, description="领取端名称别名")
    receiver: str | None = Field(default=None, max_length=100, description="领取端名称别名")
    receipt: str | None = Field(default=None, description="资格回执令牌")
    receipt_token: str | None = Field(default=None, description="资格回执令牌")
    eligibility_receipt: str | None = Field(default=None, description="资格回执令牌")
    token: str | None = Field(default=None, description="资格回执令牌")
    business_date: str | None = Field(default=None, description="业务日 YYYY-MM-DD")
    business_day: str | None = Field(default=None, description="业务日 YYYY-MM-DD")
    reference: str | None = Field(default=None, description="希望领取的投递编号")
    task_id: str | None = Field(default=None, description="希望领取的投递编号")
    task_ref: str | None = Field(default=None, description="希望领取的投递编号")
    preferred_task: str | None = Field(default=None, description="希望领取的投递编号")
    wait_rounds: int | None = Field(default=None, ge=0, le=20, description="短等轮数")
    wait_seconds: float | None = Field(default=None, ge=0, le=10, description="短等秒数")
    wait_ms: float | None = Field(default=None, ge=0, le=10000, description="短等毫秒")
    wait: bool | None = Field(default=None, description="是否短等一轮")
    short_wait: bool | None = Field(default=None, description="是否短等一轮")


class Eligibility(BaseModel):
    worker: str = Field(default="", max_length=100, description="接收端名称")
    worker_id: str = Field(default="", max_length=100, description="接收端标识")
    endpoint: str | None = Field(default=None, max_length=100, description="接收端名称别名")
    receiver: str | None = Field(default=None, max_length=100, description="接收端名称别名")
    business_date: str | None = Field(default=None, description="业务日 YYYY-MM-DD")
    business_day: str | None = Field(default=None, description="业务日 YYYY-MM-DD")
    wait_rounds: int | None = Field(default=None, ge=0, le=20, description="短等轮数")
    wait_seconds: float | None = Field(default=None, ge=0, le=10, description="短等秒数")
    wait: bool | None = Field(default=None, description="是否短等一轮")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0, target_endpoint TEXT)"
            )
            columns = {
                row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")
            }
            if "target_endpoint" not in columns:
                conn.execute("ALTER TABLE deliveries ADD COLUMN target_endpoint TEXT")
            ensure_quota_tables(conn)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
        target_endpoint=_target(row),
    )


def _target(row) -> str | None:
    try:
        return row["target_endpoint"]
    except (IndexError, KeyError):
        return None


def _concurrent_used(conn, worker: str, now: float) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM deliveries WHERE worker=? AND done=0 AND COALESCE(expires,0)>?",
        (worker, now),
    ).fetchone()
    return int(row[0]) if row else 0


def _release_expired(conn, now: float) -> None:
    conn.execute(
        "UPDATE deliveries SET worker=NULL,token=NULL,expires=NULL "
        "WHERE done=0 AND COALESCE(expires,0)<=?",
        (now,),
    )


def _eligible(conn, worker: str, wanted: str | None):
    candidates = conn.execute(
        "SELECT * FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id",
        (time.time(),),
    ).fetchall()
    candidates = [row for row in candidates if target_allows(_target(row), worker)]
    if wanted:
        preferred = [
            row for row in candidates
            if wanted in (str(row["reference"]), str(row["id"]))
        ]
        if preferred:
            return preferred
    return candidates


def _target_label(targets: list[str] | None, fallback: str | None) -> str | None:
    if targets:
        return ",".join(str(item).strip() for item in targets if str(item).strip())
    return fallback


@router.post("/eligibility")
def eligibility(item: Eligibility):
    """资格回执：按接收端与业务日核验每日额度与并发占用。"""

    with database() as conn:
        now = time.time()
        worker = requested_worker(item)
        if not worker:
            raise HTTPException(400, "缺少接收端名称")
        business_date = normalize_business_date(requested_business_date(item))
        _release_expired(conn, now)
        snapshot = usage_snapshot(conn, worker, business_date, _concurrent_used(conn, worker, now))
        limit = limit_state(snapshot)
        token = issue_receipt(
            conn,
            worker,
            business_date,
            eligible=limit is None,
            limit_kind=None if limit is None else limit["kind"],
            now=now,
        )
        return eligibility_payload(
            worker=worker,
            business_date=business_date,
            token=token,
            snapshot=snapshot,
            limit=limit,
        )


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message,target_endpoint) VALUES (?,?,?) "
            "ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message, _target_label(item.target_endpoints, item.target_endpoint)),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


def _receipt_context(conn, item: Lease):
    receipt_token = requested_receipt_value(item)
    receipt_row = None
    if receipt_token:
        receipt_row = find_receipt(conn, receipt_token)
        if receipt_row is None:
            raise HTTPException(409, "资格回执无效或不存在")
    worker = requested_worker(item, receipt_row)
    business_date = requested_business_date(item)
    if receipt_row is not None:
        if not worker:
            worker = str(receipt_row["worker"])
        if not business_date:
            business_date = str(receipt_row["business_date"])
        elif normalize_business_date(business_date) != str(receipt_row["business_date"]):
            raise HTTPException(409, "资格回执与本次业务日不一致")
        if str(receipt_row["worker"]) != worker:
            raise HTTPException(409, "资格回执不属于该接收端")
    return receipt_token, receipt_row, worker, normalize_business_date(business_date)


def _acquire(conn, item: Lease):
    now = time.time()
    _release_expired(conn, now)
    receipt_token, receipt_row, worker, business_date = _receipt_context(conn, item)
    if not worker:
        raise HTTPException(400, "缺少接收端名称")
    if receipt_row is not None and receipt_row["consumed_at"] is not None:
        receipt_token = None
    tasks = _eligible(conn, worker, requested_task_value(item))
    snapshot = usage_snapshot(conn, worker, business_date, _concurrent_used(conn, worker, now))
    limit = limit_state(snapshot)
    if limit is not None:
        return None, blocked_detail(limit, snapshot, "blocked")
    if tasks:
        row = tasks[0]
        token = uuid4().hex
        expires = now + 60
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (worker, token, expires, row["id"]),
        )
        record_allocation(conn, worker, business_date, str(row["reference"]), now)
        if receipt_token:
            consume_receipt(conn, receipt_token, str(row["reference"]), now)
        snapshot = usage_snapshot(
            conn,
            worker,
            business_date,
            _concurrent_used(conn, worker, now),
            exclude_task=str(row["reference"]),
        )
        return {
            "ok": True,
            "worker": worker,
            "endpoint": worker,
            "receiver": worker,
            "business_date": business_date,
            "business_day": business_date,
            "id": row["id"],
            "reference": row["reference"],
            "token": token,
            "lease_token": token,
            "receipt": receipt_token,
            "receipt_token": receipt_token,
            "eligibility_receipt": receipt_token,
            "expires": expires,
            "lease_until": expires,
            "limit": None,
            "limit_type": None,
            "actual_limit": None,
            **claim_quota_fields(snapshot),
        }, None
    if tasks:
        return None, blocked_detail(limit, snapshot, "blocked")
    return None, None


@router.post("/claim")
def claim(item: Lease):
    """领取：先按资格回执核验，再在同一个写事务内分配租约。"""

    deadline = time.time() + wait_budget(item)
    while True:
        with database() as conn:
            result, blocked = _acquire(conn, item)
        if result is not None:
            return result
        if time.time() >= deadline:
            break
        time.sleep(min(0.1, max(0.0, deadline - time.time())))
    if blocked is not None:
        raise HTTPException(409, blocked)
    raise HTTPException(409, "暂时没有可领取的投递")


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        now = time.time()
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["done"]:
            # 重复投递同一完成回执：原记录已是已完成，不再重复释放任何名额。
            if row["token"] == receipt.token:
                return dict(id=job_id, state="已完成", replayed=True)
            raise HTTPException(409, "该投递已由其它租约完成")
        if row["token"] != receipt.token:
            raise HTTPException(409, "租约已失效，重新领取后确认")
        if (row["expires"] or 0) <= now:
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        return dict(id=job_id, state="已完成")
