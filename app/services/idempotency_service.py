import hashlib
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import HTTPException, status
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models import IdempotencyKey


def compute_request_hash(payload: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 digest of a JSON-serializable request body."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def acquire_idempotency_slot(
    session: AsyncSession,
    *,
    user_id: uuid.UUID,
    endpoint: str,
    idempotency_key: str,
    request_hash: str,
) -> uuid.UUID | tuple[int, dict[str, Any]]:
    """Claim an idempotency slot or return a previously stored response for replay.

    Returns:
        - `uuid.UUID` of the newly claimed `IN_PROGRESS` slot when this request owns execution.
        - `(response_status, response_body)` when an identical completed request is replayed.
    """
    slot_id = uuid.uuid4()
    now = datetime.now(UTC)
    expires_at = now + timedelta(seconds=settings.idempotency_ttl_seconds)

    stmt = (
        pg_insert(IdempotencyKey)
        .values(
            id=slot_id,
            user_id=user_id,
            endpoint=endpoint,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            status="IN_PROGRESS",
            expires_at=expires_at,
        )
        .on_conflict_do_nothing(
            index_elements=["user_id", "endpoint", "idempotency_key"],
        )
        .returning(IdempotencyKey.id)
    )
    inserted_id = (await session.execute(stmt)).scalar_one_or_none()
    if inserted_id is not None:
        return inserted_id

    existing_stmt = select(IdempotencyKey).where(
        IdempotencyKey.user_id == user_id,
        IdempotencyKey.endpoint == endpoint,
        IdempotencyKey.idempotency_key == idempotency_key,
    )
    existing = (await session.execute(existing_stmt)).scalar_one()

    if existing.request_hash != request_hash:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Idempotency-Key reused with a different request payload",
        )

    if existing.status != "COMPLETED" or existing.response_body is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Request with this Idempotency-Key is already in progress",
        )

    status_code = existing.response_status or status.HTTP_201_CREATED
    return status_code, existing.response_body


async def complete_idempotency_slot(
    session: AsyncSession,
    *,
    slot_id: uuid.UUID,
    response_status: int,
    response_body: dict[str, Any],
) -> None:
    """Persist final response status and JSON body within the caller's transaction."""
    await session.execute(
        update(IdempotencyKey)
        .where(IdempotencyKey.id == slot_id)
        .values(
            status="COMPLETED",
            response_status=response_status,
            response_body=response_body,
        )
    )
