from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

JobStatus = Literal["created", "processing", "clustering", "completed", "failed"]
ImageStatus = Literal["uploaded", "queued", "processing", "processed", "failed"]


class JobCreate(BaseModel):
    name: str | None = Field(default=None, max_length=500)


class JobCreated(BaseModel):
    job_id: UUID
    status: JobStatus


class JobSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    job_id: UUID
    name: str | None
    status: JobStatus
    total_images: int
    processed_images: int
    failed_images: int
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None


class JobDetail(JobSummary):
    queued_images: int
    percent_complete: float


class ImageSummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    image_id: UUID
    status: ImageStatus
    filename: str
    cluster_id: int | None


class ImageMetadata(ImageSummary):
    job_id: UUID
    content_type: str
    size_bytes: int
    minio_key: str
    phash: str | None
    error: str | None
    retries: int
    created_at: datetime
    processed_at: datetime | None


class ImageStatusUpdate(BaseModel):
    status: ImageStatus
    phash: str | None = None
    cluster_id: int | None = None
    error: str | None = None
    retries: int | None = Field(default=None, ge=0)

class UploadFailure(BaseModel):
    filename: str
    error: str


class MultiUploadResponse(BaseModel):
    job_id: UUID
    image_ids: list[UUID]
    failures: list[UploadFailure]


class SingleUploadResponse(BaseModel):
    job_id: UUID
    image_id: UUID


class ResultImage(BaseModel):
    image_id: UUID
    filename: str
    url: str


class ResultGroup(BaseModel):
    cluster_id: int
    images: list[ResultImage]


class JobResults(BaseModel):
    job_id: UUID
    groups: list[ResultGroup]
    duplicate_groups: list[list[ResultImage]]
