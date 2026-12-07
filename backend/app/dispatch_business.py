"""真实派发业务工作流：异步任务入队、租约领取、回执确认、路由匹配。"""
from __future__ import annotations

from datetime import datetime, timedelta
from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4
from typing import Any

from fastapi import APIRouter, HTTPException, Query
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

router = APIRouter(prefix="/api/business", tags=["业务工作流"])


class DispatchRequest(BaseModel):
    task_type: str = Field(min_length=1, description="任务类型：故障报修/困人救援/维保计划/监察任务")
    task_ref: str = Field(min_length=1, description="关联任务编号")
    message: str = Field(min_length=1, max_length=2000, description="派发消息内容")
    priority: int = Field(default=1, ge=1, le=5, description="优先级1-5")
    target_endpoint: str | None = Field(
        default=None, description="目标接收端；留空按路由规则匹配"
    )
    target_endpoints: list[str] | None = Field(
        default=None, description="可执行本任务的接收端列表"
    )


class ClaimRequest(BaseModel):
    worker: str = Field(default="", max_length=100, description="领取端名称")
    worker_id: str = Field(default="", description="领取端标识")
    endpoint: str | None = Field(default=None, description="领取端名称别名")
    receiver: str | None = Field(default=None, description="领取端名称别名")
    receipt: str | None = Field(default=None, description="资格回执令牌")
    receipt_token: str | None = Field(default=None, description="资格回执令牌")
    eligibility_receipt: str | None = Field(default=None, description="资格回执令牌")
    token: str | None = Field(default=None, description="资格回执令牌")
    business_date: str | None = Field(default=None, description="业务日 YYYY-MM-DD")
    business_day: str | None = Field(default=None, description="业务日 YYYY-MM-DD")
    task_id: str | None = Field(default=None, description="希望领取的任务编号")
    task_ref: str | None = Field(default=None, description="希望领取的关联任务编号")
    reference: str | None = Field(default=None, description="希望领取的任务编号")
    preferred_task: str | None = Field(default=None, description="希望领取的任务")
    task: str | None = Field(default=None, description="希望领取的任务")
    wait_rounds: int | None = Field(default=None, ge=0, le=20, description="短等轮数")
    wait_seconds: float | None = Field(default=None, ge=0, le=10, description="短等秒数")
    wait_ms: float | None = Field(default=None, ge=0, le=10000, description="短等毫秒")
    wait: bool | None = Field(default=None, description="是否短等一轮")
    short_wait: bool | None = Field(default=None, description="是否短等一轮")


class EligibilityRequest(BaseModel):
    worker: str = Field(default="", max_length=100, description="接收端名称")
    worker_id: str = Field(default="", description="接收端标识")
    endpoint: str | None = Field(default=None, description="接收端名称别名")
    receiver: str | None = Field(default=None, description="接收端名称别名")
    business_date: str | None = Field(default=None, description="业务日 YYYY-MM-DD")
    business_day: str | None = Field(default=None, description="业务日 YYYY-MM-DD")
    wait_rounds: int | None = Field(default=None, ge=0, le=20, description="短等轮数")
    wait_seconds: float | None = Field(default=None, ge=0, le=10, description="短等秒数")
    wait: bool | None = Field(default=None, description="是否短等一轮")


class AckRequest(BaseModel):
    token: str = Field(min_length=1, max_length=100, description="租约令牌")
    result: str = Field(default="完成", description="回执结果")
    summary: str = Field(default="", description="完成摘要")


class LeaseRenewRequest(BaseModel):
    token: str = Field(min_length=1, max_length=100, description="租约令牌")
    duration_minutes: int = Field(default=30, ge=5, le=480, description="续约时长(分钟)")


@contextmanager
def dispatch_db():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute("""CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY,
                task_id TEXT UNIQUE NOT NULL,
                task_type TEXT NOT NULL,
                task_ref TEXT NOT NULL,
                message TEXT NOT NULL,
                priority INTEGER DEFAULT 1,
                target_endpoint TEXT,
                status TEXT DEFAULT 'pending',
                worker TEXT,
                token TEXT,
                lease_until REAL,
                result TEXT,
                summary TEXT,
                created_at REAL,
                dispatched_at REAL,
                completed_at REAL
            )""")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS route_rules ("
                "id INTEGER PRIMARY KEY,"
                "message_type TEXT NOT NULL,"
                "endpoint_name TEXT NOT NULL,"
                "priority INTEGER DEFAULT 1,"
                "enabled INTEGER DEFAULT 1,"
                "UNIQUE(message_type, endpoint_name)"
                ")"
            )
            ensure_quota_tables(conn)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _resolve_endpoint(message_type: str, conn) -> str | None:
    """根据消息类型自动匹配目标端"""
    row = conn.execute(
        "SELECT endpoint_name FROM route_rules WHERE message_type=? AND enabled=1 "
        "ORDER BY priority LIMIT 1",
        (message_type,),
    ).fetchone()
    return row["endpoint_name"] if row else None


def _concurrent_used(conn, worker: str, now: float) -> int:
    """实际并发占用：仍在租约有效期内、尚未完成的任务数。"""

    row = conn.execute(
        "SELECT COUNT(*) FROM tasks WHERE worker=? AND status='claimed' AND lease_until>?",
        (worker, now),
    ).fetchone()
    return int(row[0]) if row else 0


def _clear_expired(conn, now: float) -> None:
    conn.execute(
        "UPDATE tasks SET status='pending',worker=NULL,token=NULL,"
        "lease_until=NULL,dispatched_at=NULL "
        "WHERE status='claimed' AND lease_until<=?",
        (now,),
    )


def _target_label(targets: list[str] | None, fallback: str | None) -> str | None:
    if targets:
        return ",".join(str(item).strip() for item in targets if str(item).strip())
    return fallback


def _eligible_tasks(conn, worker: str, wanted: str | None):
    """当前状态下该接收端可执行的任务，按优先级排序。

    可执行接收端由派发时的目标端点列表决定；列表为空即待路由，任何端都可执行。
    指定了期望任务但它已被别的端领走时，同一笔请求可以改领另一笔合资格任务。
    """

    candidates = conn.execute(
        "SELECT * FROM tasks WHERE status='pending' OR (status='claimed' AND lease_until<=?) "
        "ORDER BY priority DESC, created_at, id",
        (time.time(),),
    ).fetchall()
    candidates = [row for row in candidates if target_allows(row["target_endpoint"], worker)]
    if wanted:
        preferred = [
            row for row in candidates
            if wanted in (str(row["task_id"]), str(row["task_ref"])) or wanted == str(row["id"])
        ]
        if preferred:
            return preferred
    return candidates


def _claim_response(conn, row, worker: str, business_date: str, now: float) -> dict[str, Any]:
    token = uuid4().hex
    lease_until = now + 3600  # 60 minutes
    conn.execute(
        "UPDATE tasks SET status='claimed',worker=?,token=?,lease_until=?,"
        "dispatched_at=? WHERE id=?",
        (worker, token, lease_until, now, row["id"]),
    )
    record_allocation(conn, worker, business_date, str(row["task_id"]), now)
    snapshot = usage_snapshot(
        conn,
        worker,
        business_date,
        _concurrent_used(conn, worker, now),
        exclude_task=str(row["task_id"]),
    )
    return {
        "ok": True,
        "worker": worker,
        "endpoint": worker,
        "receiver": worker,
        "business_date": business_date,
        "business_day": business_date,
        "id": row["id"],
        "task_id": row["task_id"],
        "task_ref": row["task_ref"],
        "task_type": row["task_type"],
        "token": token,
        "lease_token": token,
        "lease_until": lease_until,
        "lease_until_readable": datetime.fromtimestamp(lease_until).isoformat(),
        **claim_quota_fields(snapshot),
    }


@router.post("/eligibility")
def check_eligibility(req: EligibilityRequest):
    """接收资格核验：按接收端与业务日检查每日额度和并发占用。"""

    with dispatch_db() as conn:
        now = time.time()
        worker = requested_worker(req)
        business_date = normalize_business_date(requested_business_date(req))
        if not worker:
            raise HTTPException(400, detail="缺少接收端名称")
        _clear_expired(conn, now)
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


@router.post("/dispatch")
def create_dispatch(req: DispatchRequest):
    """创建派发任务：根据消息类型自动匹配目标端并入队"""
    with dispatch_db() as conn:
        task_id = f"TASK-{datetime.now().strftime('%Y%m%d%H%M%S')}-{uuid4().hex[:6]}"
        target = _target_label(req.target_endpoints, req.target_endpoint) or _resolve_endpoint(
            req.task_type, conn
        )
        now = time.time()
        conn.execute(
            "INSERT INTO tasks(task_id,task_type,task_ref,message,priority,target_endpoint,"
            "status,created_at) VALUES (?,?,?,?,?,?,?,?)",
            (task_id, req.task_type, req.task_ref, req.message, req.priority,
             target, "pending", now),
        )
        return {
            "ok": True,
            "task_id": task_id,
            "target_endpoint": target or "待路由",
            "status": "pending",
            "message": f"任务{task_id}已入队",
        }


def _receipt_context(conn, req: ClaimRequest):
    """回执令牌、接收端与业务日：回执可补齐请求中未重复声明的信息。"""

    receipt_token = requested_receipt_value(req)
    receipt_row = None
    if receipt_token:
        receipt_row = find_receipt(conn, receipt_token)
        if receipt_row is None:
            raise HTTPException(409, detail="资格回执无效或不存在")
    worker = requested_worker(req, receipt_row)
    business_date = requested_business_date(req)
    if receipt_row is not None:
        if not worker:
            worker = str(receipt_row["worker"])
        if not business_date:
            business_date = str(receipt_row["business_date"])
        elif normalize_business_date(business_date) != str(receipt_row["business_date"]):
            raise HTTPException(409, detail="资格回执与本次业务日不一致")
        if str(receipt_row["worker"]) != worker:
            raise HTTPException(409, detail="资格回执不属于该接收端")
    return receipt_token, receipt_row, worker, normalize_business_date(business_date)


def _acquire_with_receipt(conn, req: ClaimRequest):
    """一次领取尝试；返回 (响应, 限制信息)，没有可办任务时响应为 None。"""

    now = time.time()
    _clear_expired(conn, now)
    receipt_token, receipt_row, worker, business_date = _receipt_context(conn, req)
    if not worker:
        raise HTTPException(400, detail="缺少接收端名称")
    if receipt_row is not None and receipt_row["consumed_at"] is not None:
        # 回执只能用于一次有效领取；再次出示时仍按当前实际占用重新核验。
        receipt_token = None
    tasks = _eligible_tasks(conn, worker, requested_task_value(req))
    snapshot = usage_snapshot(conn, worker, business_date, _concurrent_used(conn, worker, now))
    limit = limit_state(snapshot)
    if limit is not None:
        return None, blocked_detail(limit, snapshot, "blocked")
    if tasks:
        row = tasks[0]
        if receipt_token:
            consume_receipt(conn, receipt_token, str(row["task_id"]), now)
        response = _claim_response(conn, row, worker, business_date, now)
        response.update(
            {
                "limit": None,
                "limit_type": None,
                "actual_limit": None,
                "receipt": receipt_token,
                "receipt_token": receipt_token,
                "eligibility_receipt": receipt_token,
            }
        )
        return response, None
    return None, None


@router.post("/claim")
def claim_task(req: ClaimRequest):
    """领取任务：先用资格回执核验额度，再分配租约令牌。

    资格回执与领取在同一写事务中核验；本次没有可办任务而上限收紧时，
    可以按 wait_rounds/wait_seconds 短等一轮，等待其他任务的完成回执释放占用。
    """

    deadline = time.time() + wait_budget(req)
    while True:
        with dispatch_db() as conn:
            response, blocked = _acquire_with_receipt(conn, req)
        if response is not None:
            return response
        if time.time() >= deadline:
            break
        time.sleep(min(0.1, max(0.0, deadline - time.time())))

    if blocked is not None:
        raise HTTPException(409, detail=blocked)

    raise HTTPException(409, detail="暂无可领取的任务")


@router.post("/ack")
def acknowledge_task(req: AckRequest):
    """回执确认：验证租约令牌，记录完成时间和结果"""
    with dispatch_db() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM tasks WHERE token=? AND (status='claimed' OR status='completed')",
            (req.token,),
        ).fetchone()
        if row is None:
            raise HTTPException(404, detail="租约无效或任务不存在")
        if row["status"] == "completed":
            # 重复投递相同完成回执：返回原结果，不再重复释放其它任务的占用。
            return {
                "ok": True,
                "task_id": row["task_id"],
                "status": "completed",
                "replayed": True,
                "dispatch_to_complete_hours": round(
                    (now - row["created_at"]) / 3600, 2
                ),
            }
        if (row["lease_until"] or 0) < now:
            raise HTTPException(409, detail="租约已过期，请重新领取")
        conn.execute(
            "UPDATE tasks SET status='completed',result=?,summary=?,completed_at=? "
            "WHERE id=?",
            (req.result, req.summary, now, row["id"]),
        )
        return {
            "ok": True,
            "task_id": row["task_id"],
            "status": "completed",
            "released_concurrent": True,
            "dispatch_to_complete_hours": round(
                (now - row["created_at"]) / 3600, 2
            ),
        }


@router.post("/renew-lease")
def renew_lease(req: LeaseRenewRequest):
    """续约：延长租约令牌有效期"""
    with dispatch_db() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM tasks WHERE token=? AND status='claimed'", (req.token,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, detail="租约不存在")
        new_lease = max(now, row["lease_until"]) + req.duration_minutes * 60
        conn.execute("UPDATE tasks SET lease_until=? WHERE id=?", (new_lease, row["id"]))
        return {
            "ok": True,
            "task_id": row["task_id"],
            "lease_until": new_lease,
            "lease_until_readable": datetime.fromtimestamp(new_lease).isoformat(),
        }


@router.post("/auto-release-expired")
def auto_release_expired():
    """自动释放过期租约：将超时未完成的claimed任务重置为pending"""
    with dispatch_db() as conn:
        now = time.time()
        cursor = conn.execute(
            "UPDATE tasks SET status='pending',worker=NULL,token=NULL,"
            "lease_until=NULL,dispatched_at=NULL "
            "WHERE status='claimed' AND lease_until<?",
            (now,),
        )
        count = cursor.rowcount
        return {"ok": True, "released_count": count, "message": f"已释放{count}条过期租约"}


@router.get("/tasks")
def list_tasks(
    status: str | None = Query(None),
    task_type: str | None = Query(None),
    limit: int = Query(50, ge=1, le=200),
):
    """列出业务任务列表"""
    with dispatch_db() as conn:
        query = "SELECT * FROM tasks WHERE 1=1"
        params: list[Any] = []
        if status:
            query += " AND status=?"
            params.append(status)
        if task_type:
            query += " AND task_type=?"
            params.append(task_type)
        query += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        rows = conn.execute(query, params).fetchall()
        return [dict(row) for row in rows]


@router.post("/route-rules")
def add_route_rule(
    message_type: str = Query(description="消息类型"),
    endpoint_name: str = Query(description="目标端名称"),
    priority: int = Query(1),
):
    """注册路由规则：消息类型到目标端的映射"""
    with dispatch_db() as conn:
        try:
            conn.execute(
                "INSERT INTO route_rules(message_type,endpoint_name,priority) VALUES (?,?,?)",
                (message_type, endpoint_name, priority),
            )
            return {"ok": True, "message": f"路由规则已注册：{message_type} -> {endpoint_name}"}
        except sqlite3.IntegrityError:
            raise HTTPException(409, detail="该路由规则已存在")


@router.get("/route-rules")
def list_route_rules():
    """列出所有路由规则"""
    with dispatch_db() as conn:
        rows = conn.execute(
            "SELECT * FROM route_rules ORDER BY message_type,priority"
        ).fetchall()
        return [dict(row) for row in rows]


@router.get("/rescue-time-calc/{rescue_id}")
def calculate_rescue_time(rescue_id: int):
    """计算困人救援时间差：响应时间和解救耗时"""
    from app.store import store

    row = store.find("rescue", rescue_id)
    if not row:
        raise HTTPException(404, detail=f"救援记录{rescue_id}不存在")

    trapped_time = row.get("困人时间", "")
    arrive_time = row.get("到达时间", "")
    rescue_time = row.get("解救时间", "")

    result = {"rescue_id": rescue_id}
    try:
        if trapped_time and arrive_time:
            t1 = datetime.strptime(trapped_time, "%Y-%m-%d %H:%M")
            t2 = datetime.strptime(arrive_time, "%Y-%m-%d %H:%M")
            result["response_minutes"] = (t2 - t1).total_seconds() / 60
            result["response_readable"] = f"{int(result['response_minutes'])}分钟"
        if arrive_time and rescue_time:
            t2 = datetime.strptime(arrive_time, "%Y-%m-%d %H:%M")
            t3 = datetime.strptime(rescue_time, "%Y-%m-%d %H:%M")
            result["rescue_minutes"] = (t3 - t2).total_seconds() / 60
            result["rescue_readable"] = f"{int(result['rescue_minutes'])}分钟"
        if trapped_time and rescue_time:
            t1 = datetime.strptime(trapped_time, "%Y-%m-%d %H:%M")
            t3 = datetime.strptime(rescue_time, "%Y-%m-%d %H:%M")
            result["total_minutes"] = (t3 - t1).total_seconds() / 60
            result["total_readable"] = f"{int(result['total_minutes'])}分钟"
    except ValueError:
        result["error"] = "时间格式解析失败，请使用 YYYY-MM-DD HH:MM 格式"
    return result


@router.get("/reg-code-validate")
def validate_reg_code(code: str = Query(description="注册代码")):
    """验证电梯注册代码格式 TJ-XXXXX"""
    import re
    pattern = r'^TJ-\d{7,8}$'
    is_valid = bool(re.match(pattern, code))
    return {
        "reg_code": code,
        "valid": is_valid,
        "format": "TJ-XXXXXXX (TJ-后7-8位数字)",
        "message": "格式正确" if is_valid else "格式应为 TJ-加7-8位数字，如 TJ-20230001",
    }


@router.get("/next-annual-date")
def calc_next_annual_date(last_date: str = Query(description="上次年检日期 YYYY-MM-DD")):
    """根据年检日期自动计算下次年检（一年后）"""
    try:
        dt = datetime.strptime(last_date, "%Y-%m-%d")
        next_date = dt.replace(year=dt.year + 1)
        days_left = (next_date - datetime.now()).days
        return {
            "last_annual": last_date,
            "next_annual": next_date.strftime("%Y-%m-%d"),
            "days_remaining": days_left,
            "overdue": days_left < 0,
            "warning": "已过期，请尽快安排年检" if days_left < 0 else
                       f"还有{days_left}天到期" if days_left <= 30 else "",
        }
    except ValueError:
        raise HTTPException(400, detail="日期格式错误，请使用 YYYY-MM-DD")


@router.get("/fault-rate/{elevator_code}")
def calc_fault_rate(elevator_code: str):
    """计算电梯故障率：故障次数/运行次数"""
    from app.store import store

    runtime_rows = [
        r for r in store.rows("runtime") if r.get("电梯编号") == elevator_code
    ]
    if not runtime_rows:
        raise HTTPException(404, detail=f"未找到电梯{elevator_code}的运行数据")

    total_runs = 0
    total_faults = 0
    for row in runtime_rows:
        try:
            total_runs += int(row.get("运行次数", 0))
            total_faults += int(row.get("故障次数", 0))
        except (ValueError, TypeError):
            pass

    fault_rate = round((total_faults / total_runs) * 100, 4) if total_runs > 0 else 0
    return {
        "elevator_code": elevator_code,
        "total_runs": total_runs,
        "total_faults": total_faults,
        "fault_rate_percent": fault_rate,
        "severity": "严重" if fault_rate > 0.1 else "警告" if fault_rate > 0.05 else "正常",
    }