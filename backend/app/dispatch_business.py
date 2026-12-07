"""真实派发业务工作流：异步任务入队、租约领取、回执确认、路由匹配。

The business queue is authoritative for shared jobs.  It shares
:mod:`app.dispatch_store` with the legacy entry point so a migrated delivery
keeps a single lease: the old client may still acknowledge the original lease,
the new client may renew it, and neither surface can hand the same job out twice.
"""

from __future__ import annotations

from datetime import datetime
import sqlite3
from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from app import dispatch_store

router = APIRouter(prefix="/api/business", tags=["业务工作流"])


class DispatchRequest(BaseModel):
    task_type: str = Field(min_length=1, description="任务类型：故障报修/困人救援/维保计划/监察任务")
    task_ref: str = Field(min_length=1, description="关联任务编号")
    message: str = Field(min_length=1, max_length=2000, description="派发消息内容")
    priority: int = Field(default=1, ge=1, le=5, description="优先级1-5")


class ClaimRequest(BaseModel):
    worker: str = Field(min_length=1, max_length=100, description="领取端名称")
    worker_id: str = Field(default="", description="领取端标识")


class AckRequest(BaseModel):
    token: str = Field(min_length=1, max_length=100, description="租约令牌")
    result: str = Field(default="完成", description="回执结果")
    summary: str = Field(default="", description="完成摘要")


class LeaseRenewRequest(BaseModel):
    token: str = Field(min_length=1, max_length=100, description="租约令牌")
    duration_minutes: int = Field(default=30, ge=5, le=480, description="续约时长(分钟)")


@router.post("/dispatch")
def create_dispatch(req: DispatchRequest):
    """创建派发任务：根据消息类型自动匹配目标端并入队"""
    return dispatch_store.create_task(req.task_type, req.task_ref, req.message, req.priority)


@router.post("/claim")
def claim_task(req: ClaimRequest):
    """领取任务：分配租约令牌。已完成的任务永远不会被再次领取。"""
    return dispatch_store.claim_task(req.worker or req.worker_id)


@router.post("/ack")
def acknowledge_task(req: AckRequest):
    """回执确认：合法回复原租约；重复回执返回原完成记录，不重复办理。"""
    return dispatch_store.acknowledge_task(req.token, req.result, req.summary)


@router.post("/renew-lease")
def renew_lease(req: LeaseRenewRequest):
    """续约：延长原租约令牌的有效期，现场无需丢弃已合法取得的凭证。"""
    return dispatch_store.renew_task_lease(req.token, req.duration_minutes)


@router.post("/auto-release-expired")
def auto_release_expired():
    """自动释放过期租约：将超时未完成的claimed任务重置为pending"""
    return dispatch_store.auto_release_expired()


@router.get("/tasks")
def list_tasks(
    status: str | None = None,
    task_type: str | None = None,
    reference: str | None = Query(None, description="旧投递引用或任务关联编号"),
    task_id: str | None = None,
    limit: int = Query(50, ge=1, le=200),
):
    """列出业务任务列表"""
    return dispatch_store.list_tasks(
        status=status,
        task_type=task_type,
        reference=reference,
        task_id=task_id,
        limit=limit,
    )


@router.get("/tasks/{task_id}")
def task_detail(task_id: str):
    """按任务编号或旧引用找回实际业务任务及其迁移快照。"""
    task = dispatch_store.find_task(task_id)
    if task is None:
        raise HTTPException(404, detail=f"任务{task_id}不存在")
    return task


@router.get("/mode")
def mode() -> dict[str, Any]:
    return {"mode": dispatch_store.get_mode()}


@router.post("/route-rules")
def add_route_rule(
    message_type: str = Query(description="消息类型"),
    endpoint_name: str = Query(description="目标端名称"),
    priority: int = Query(1),
):
    """注册路由规则：消息类型到目标端的映射"""
    with dispatch_store.transaction() as conn:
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
    conn = dispatch_store.connect()
    try:
        dispatch_store.ensure_schema(conn)
        rows = conn.execute(
            "SELECT * FROM route_rules ORDER BY message_type,priority"
        ).fetchall()
        return [dict(row) for row in rows]
    finally:
        conn.close()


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
