"""Legacy handoff queue entry point.

The legacy ``/api/dispatch`` surface stays frozen for old clients, but every
write now goes through :mod:`app.dispatch_store`, which keeps the legacy
``deliveries`` row linked to the authoritative business task.  Migration and
rollback endpoints live here as well so the cutover can be replayed safely.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app import dispatch_store

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class Renewal(BaseModel):
    token: str = Field(min_length=1, max_length=100)
    duration_minutes: int = Field(default=30, ge=5, le=480)


class MigrationRequest(BaseModel):
    batch: str = Field(default=dispatch_store.DEFAULT_BATCH, min_length=1, max_length=100)
    references: list[str] | None = None


@router.post("/jobs")
def enqueue(item: Delivery) -> dict[str, Any]:
    """Old queue entry: duplicates return the original record, edits conflict."""
    return dispatch_store.enqueue_delivery(item.reference, item.message)


@router.get("/jobs")
def jobs() -> list[dict[str, Any]]:
    return dispatch_store.list_deliveries()


@router.get("/jobs/{job_id}")
def job(job_id: str) -> dict[str, Any]:
    """Look up by legacy id, reference or migrated task id."""
    result = dispatch_store.get_delivery(job_id)
    if result is None:
        raise HTTPException(404, "投递不存在")
    return result


@router.post("/claim")
def claim(item: Lease) -> dict[str, Any]:
    """Old clients keep claiming through the legacy entry point."""
    return dispatch_store.claim_delivery(item.worker)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt) -> dict[str, Any]:
    """Old receipts are accepted as long as their lease is still legitimate."""
    return dispatch_store.acknowledge_delivery(job_id, receipt.token)


@router.post("/jobs/{job_id}/renew-lease")
def renew(job_id: int, renewal: Renewal) -> dict[str, Any]:
    """Renew without discarding the credential the field already holds."""
    return dispatch_store.renew_delivery_lease(
        job_id, renewal.token, renewal.duration_minutes
    )


# ---------------------------------------------------------------------------
# migration / cutover control


@router.post("/migrate")
def migrate(request: MigrationRequest) -> dict[str, Any]:
    """Move legacy deliveries into the business queue.

    Replaying the same batch is idempotent: existing links report the original
    ``reference``/``task_id`` and never rewrite the stored claimant snapshot.
    """
    return dispatch_store.migrate_deliveries(request.batch, request.references)


@router.get("/migrations")
def migrations(batch: str | None = None) -> list[dict[str, Any]]:
    return dispatch_store.list_links(batch)


@router.get("/migrations/{reference}")
def migration(reference: str) -> dict[str, Any]:
    result = dispatch_store.find_link(reference)
    if result is None:
        raise HTTPException(404, "该引用尚未迁移")
    return result


@router.post("/migrate/reconcile")
def reconcile() -> dict[str, Any]:
    """Adopt tasks whose link was lost to an interrupted migration."""
    return dispatch_store.reconcile_migrations()


@router.post("/migrate/rollback")
def rollback(request: MigrationRequest) -> dict[str, Any]:
    """Point the entry back at the legacy queue without deleting any history."""
    return dispatch_store.rollback(request.batch)
