from datetime import datetime, timezone
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_db
from app.models import Image, Job
from app.schemas import (
    ImageStatus,
    ImageStatusUpdate,
    ImageSummary,
    JobCreate,
    JobCreated,
    JobDetail,
    JobSummary,
)

router = APIRouter(tags=["jobs"])


@router.post("/jobs", response_model=JobCreated, status_code=201)
async def create_job(payload: JobCreate, db: AsyncSession = Depends(get_db)) -> JobCreated:
    job = Job(name=payload.name)
    db.add(job)
    await db.commit()
    await db.refresh(job)
    return JobCreated(job_id=job.job_id, status=job.status)


@router.get("/jobs", response_model=list[JobSummary])
async def list_jobs(
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
    db: AsyncSession = Depends(get_db),
) -> list[Job]:
    result = await db.scalars(
        select(Job).order_by(Job.created_at.desc()).offset(offset).limit(limit)
    )
    return list(result)


@router.get("/jobs/{job_id}", response_model=JobDetail)
async def get_job(job_id: UUID, db: AsyncSession = Depends(get_db)) -> JobDetail:
    job = await db.get(Job, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    queued = await db.scalar(
        select(func.count()).select_from(Image).where(
            Image.job_id == job_id,
            Image.status == "queued",
        )
    )
    complete = job.processed_images + job.failed_images
    percent = 100.0 if job.total_images and complete >= job.total_images else (
        100.0 * complete / job.total_images if job.total_images else 0.0
    )
    return JobDetail(
        **JobSummary.model_validate(job).model_dump(),
        queued_images=queued or 0,
        percent_complete=round(percent, 2),
    )


@router.get("/jobs/{job_id}/images", response_model=list[ImageSummary])
async def list_job_images(
    job_id: UUID,
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
    status: ImageStatus | None = None,
    db: AsyncSession = Depends(get_db),
) -> list[Image]:
    if await db.get(Job, job_id) is None:
        raise HTTPException(status_code=404, detail="Job not found")
    query = select(Image).where(Image.job_id == job_id)
    if status is not None:
        query = query.where(Image.status == status)
    result = await db.scalars(
        query.order_by(Image.created_at.desc()).offset(offset).limit(limit)
    )
    return list(result)


@router.patch("/internal/images/{image_id}/status", response_model=ImageSummary)
async def update_image_status(
    image_id: UUID,
    payload: ImageStatusUpdate,
    db: AsyncSession = Depends(get_db),
) -> Image:
    image = await db.scalar(
        select(Image).where(Image.image_id == image_id).with_for_update()
    )
    if image is None:
        raise HTTPException(status_code=404, detail="Image not found")
    job = await db.scalar(select(Job).where(Job.job_id == image.job_id).with_for_update())
    if job is None:
        raise HTTPException(status_code=409, detail="Image has no associated job")

    previous_status = image.status
    image.status = payload.status
    if "phash" in payload.model_fields_set:
        image.phash = payload.phash
    if "cluster_id" in payload.model_fields_set:
        image.cluster_id = payload.cluster_id
    if "error" in payload.model_fields_set:
        image.error = payload.error
    if "retries" in payload.model_fields_set:
        image.retries = payload.retries
    image.processed_at = (
        datetime.now(timezone.utc)
        if payload.status in {"processed", "failed"}
        else None
    )
    job.processed_images += int(payload.status == "processed") - int(
        previous_status == "processed"
    )
    job.failed_images += int(payload.status == "failed") - int(previous_status == "failed")
    job.updated_at = datetime.now(timezone.utc)

    terminal_count = job.processed_images + job.failed_images
    if job.total_images > 0 and terminal_count >= job.total_images:
        job.status = "completed" if job.processed_images else "failed"
        job.completed_at = datetime.now(timezone.utc)
    else:
        job.status = "processing" if job.total_images else "created"
        job.completed_at = None

    await db.commit()
    await db.refresh(image)
    return image
