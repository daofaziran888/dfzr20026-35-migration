"""分析看板API：电梯安全运行多维度统计。"""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from fastapi import APIRouter, Query
from app.store import store

router = APIRouter(prefix="/api/analysis", tags=["分析看板"])


def _parse_date(date_str: str) -> datetime | None:
    try:
        return datetime.strptime(date_str, "%Y-%m-%d")
    except ValueError:
        return None


@router.get("/dashboard")
def dashboard():
    """电梯安全运行综合看板：多维度统计数据"""
    today = datetime.now().strftime("%Y-%m-%d")

    elevator_count = len(store.rows("elevator"))
    plan_count = len(store.rows("plan"))
    repair_count = len(store.rows("repair"))
    rescue_count = len(store.rows("rescue"))
    annual_count = len(store.rows("annual"))

    # 故障率统计
    total_runs = 0
    total_faults = 0
    fault_elevators: list[dict[str, Any]] = []
    for row in store.rows("runtime"):
        try:
            runs = int(row.get("运行次数", 0))
            faults = int(row.get("故障次数", 0))
            total_runs += runs
            total_faults += faults
            rate = (faults / runs * 100) if runs > 0 else 0
            if rate > 0.05:
                fault_elevators.append({
                    "code": row.get("电梯编号"),
                    "rate": round(rate, 4),
                    "faults": faults,
                })
        except (ValueError, TypeError):
            pass
    overall_fault_rate = round((total_faults / total_runs) * 100, 4) if total_runs > 0 else 0

    # 维保计划状态统计
    plans = store.rows("plan")
    plan_statuses = {}
    for p in plans:
        s = p.get("status", "未知")
        plan_statuses[s] = plan_statuses.get(s, 0) + 1

    # 合同到期预警（30天内）
    expiring_contracts = []
    for c in store.rows("contract"):
        expiry = c.get("到期日期", "")
        if expiry:
            dt = _parse_date(expiry)
            if dt:
                days = (dt - datetime.now()).days
                if 0 <= days <= 30:
                    expiring_contracts.append({
                        "contract_no": c.get("合同编号"),
                        "use_unit": c.get("使用单位"),
                        "expiry": expiry,
                        "days_left": days,
                    })

    # 年检到期预警
    annual_due = []
    for e in store.rows("elevator"):
        last_date = e.get("年检日期", "")
        if last_date:
            dt = _parse_date(last_date)
            if dt:
                next_dt = dt.replace(year=dt.year + 1)
                days = (next_dt - datetime.now()).days
                if days <= 60:
                    annual_due.append({
                        "reg_code": e.get("注册代码"),
                        "unit": e.get("使用单位"),
                        "last_annual": last_date,
                        "next_annual": next_dt.strftime("%Y-%m-%d"),
                        "days_left": days,
                    })

    # 满意度评分统计
    scores = []
    for s in store.rows("satisfy"):
        try:
            scores.append(int(s.get("评分", 0)))
        except (ValueError, TypeError):
            pass
    avg_score = round(sum(scores) / len(scores), 1) if scores else 0

    # 黑名单单位
    blacklist_count = len([
        b for b in store.rows("blacklist") if b.get("status") == "生效"
    ])

    return {
        "date": today,
        "overview": {
            "total_elevators": elevator_count,
            "total_plans": plan_count,
            "total_repairs": repair_count,
            "total_rescues": rescue_count,
            "total_annuals": annual_count,
        },
        "safety_metrics": {
            "overall_fault_rate_percent": overall_fault_rate,
            "fault_elevators": fault_elevators,
            "avg_satisfaction_score": avg_score,
            "blacklist_units": blacklist_count,
        },
        "plan_status": plan_statuses,
        "warnings": {
            "expiring_contracts": expiring_contracts,
            "annual_inspection_due": annual_due,
        },
    }


@router.get("/elevator-stats/{reg_code}")
def elevator_detail_stats(reg_code: str):
    """单台电梯的运行统计数据"""
    repairs = [r for r in store.rows("repair") if r.get("电梯编号") == reg_code]
    rescues = [r for r in store.rows("rescue") if r.get("电梯编号") == reg_code]
    annuals = [r for r in store.rows("annual") if r.get("电梯编号") == reg_code]
    runtime_data = [r for r in store.rows("runtime") if r.get("电梯编号") == reg_code]

    # 故障率
    total_runs = sum(int(r.get("运行次数", 0)) for r in runtime_data)
    total_faults = sum(int(r.get("故障次数", 0)) for r in runtime_data)
    fault_rate = round((total_faults / total_runs) * 100, 4) if total_runs > 0 else 0

    return {
        "reg_code": reg_code,
        "repair_count": len(repairs),
        "rescue_count": len(rescues),
        "annual_count": len(annuals),
        "total_runtime_runs": total_runs,
        "total_faults": total_faults,
        "fault_rate_percent": fault_rate,
        "recent_repairs": [
            {"fault": r.get("故障现象"), "time": r.get("报修时间"), "status": r.get("status")}
            for r in repairs[-3:]
        ],
    }


@router.get("/dag-flow/{task_ref}")
def dag_flow(task_ref: str):
    """DAG流程可视化数据：展示派发-领取-回执完整链路"""
    from app import dispatch_store

    # Old references and new task ids may both be used to query; each task's
    # real dispatch/claim/receipt chain is reported independently.
    tasks = dispatch_store.tasks_for_reference_or_task(task_ref)
    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, Any]] = []

    node_id = 1
    for task in tasks:
        nodes.append({
            "id": node_id,
            "label": task.get("task_type", "未知"),
            "status": task.get("status", "pending"),
            "detail": {
                "task_id": task.get("task_id"),
                "reference": task.get("reference"),
                "worker": task.get("worker"),
                "created": task.get("created_at"),
                "completed": task.get("completed_at"),
            },
        })
        if node_id > 1:
            edges.append({"from": node_id - 1, "to": node_id})
        node_id += 1

    return {
        "task_ref": task_ref,
        "nodes": nodes,
        "edges": edges,
        "total_steps": len(nodes),
    }