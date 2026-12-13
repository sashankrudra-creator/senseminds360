"""FastAPI read endpoint for the SenseMinds 360 processing & frontend handoff."""

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

from config import load_config
from db import ReadingRepository, create_repository


class ReadingOut(BaseModel):
    """Canonical reading payload returned by GET /api/v1/gas/readings."""

    event_id: str
    device_id: str
    site_code: str
    plant_tag: str
    slot_at: str
    capture_at: str | None
    gas_code: str
    unit_code: str
    value: str | None
    quality: str
    reason_code: str | None


class DeviceOut(BaseModel):
    """Registered sensor metadata from gas.device."""

    device_id: str
    site_code: str
    plant_tag: str
    gas_code: str
    unit_code: str
    enabled: bool


def _parse_device_ids(
    device_id_list: list[UUID] | None,
    device_ids_csv: str | None,
) -> list[UUID] | None:
    parsed: list[UUID] = list(device_id_list or [])
    if device_ids_csv:
        for token in device_ids_csv.split(","):
            cleaned = token.strip()
            if not cleaned:
                continue
            try:
                parsed.append(UUID(cleaned))
            except ValueError as exc:
                raise HTTPException(
                    status_code=422,
                    detail=f"Invalid UUID in device_ids: {cleaned}",
                ) from exc
    return parsed or None


def create_app(repo: ReadingRepository | None = None) -> FastAPI:
    """Create the FastAPI application serving GET /api/v1/gas/readings."""
    owns_repo = repo is None

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if owns_repo:
            cfg = load_config()
            app.state.repo = create_repository(cfg.db_backend, cfg.database_url, cfg.sqlite_db_path)
        else:
            app.state.repo = repo
        try:
            yield
        finally:
            if owns_repo and app.state.repo is not None:
                app.state.repo.close()

    app = FastAPI(
        title="SenseMinds 360 Gas Monitoring API",
        version="1.0.0",
        lifespan=lifespan,
    )
    if repo is not None:
        app.state.repo = repo

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "service": "SenseMinds 360 Gas API"}

    @app.get("/api/v1/gas/devices", response_model=list[DeviceOut])
    def get_devices(
        site: str | None = Query(default=None, description="Optional site code filter"),
    ) -> list[dict]:
        return app.state.repo.list_devices(site_code=site)

    @app.get("/api/v1/gas/readings", response_model=list[ReadingOut])
    def get_readings(
        site: str = Query(..., min_length=1, description="Site code, e.g. GCB4"),
        from_ts: Annotated[datetime, Query(alias="from", description="Inclusive UTC start timestamp (ISO 8601)")] = ...,
        to_ts: Annotated[datetime, Query(alias="to", description="Exclusive UTC end timestamp (ISO 8601)")] = ...,
        device_id: list[UUID] | None = Query(default=None, description="Repeatable device UUID filter"),
        device_ids: str | None = Query(default=None, description="Comma-separated device UUIDs"),
        limit: int = Query(default=5000, ge=1, le=50000),
    ) -> list[dict]:
        if from_ts.tzinfo is None:
            from_ts = from_ts.replace(tzinfo=timezone.utc)
        if to_ts.tzinfo is None:
            to_ts = to_ts.replace(tzinfo=timezone.utc)
        if from_ts >= to_ts:
            raise HTTPException(status_code=400, detail="'from' must be strictly earlier than 'to'")

        parsed_ids = _parse_device_ids(device_id, device_ids)
        return app.state.repo.query_readings(
            site_code=site,
            window_from=from_ts,
            window_to=to_ts,
            device_ids=parsed_ids,
            limit=limit,
        )

    return app


app = create_app()
