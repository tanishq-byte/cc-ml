# ClusterFlow backend and storage

ClusterFlow accepts image datasets, stores normalized JPEGs in MinIO, records
job and image metadata in PostgreSQL, and publishes one Kafka event per accepted
image. The backend is implemented in FastAPI. `contracts/` contains temporary
ML, vector-store, and message interfaces so the team can integrate independent
layers.

## Current setup

The local Docker Compose stack has been built and started. PostgreSQL, Kafka,
MinIO, and Qdrant passed their health checks; the API readiness endpoint
reported all three of its dependencies (PostgreSQL, MinIO, Kafka) healthy. The
`images` Kafka topic was verified to have 8 partitions, and the MinIO `images`
bucket and PostgreSQL tables/indexes were verified.

The API was exercised end-to-end: a JPEG was uploaded, recorded in PostgreSQL,
written to MinIO, published to Kafka, downloaded through the API, and marked
processed through the internal status endpoint. The API tests currently pass
(`4 passed`). The live stack is available on the ports below when Docker Desktop
is running.

There is **no processing worker yet**. New images are queued and their events
are available in Kafka, but an M4 worker is needed to process them and update
their status automatically. The `worker` Compose service remains a placeholder.

## Start or stop the local stack

The local [`.env`](./.env) file is configured with development settings and is
git-ignored. [`.env.example`](./.env.example) is the tracked template. Both are
present in this workspace; do not copy the example over the local file unless
you intend to reset your local settings.

In PowerShell, start Docker Desktop and wait for its Linux engine, then run:

```powershell
docker info
docker compose up -d --build
docker compose ps
```

Use `curl.exe` (not the PowerShell `curl` alias) for the HTTP examples below.
The installed Git Bash executable for this Windows setup is
`C:\Program Files\Git\bin\bash.exe`; the WSL `bash` command may not work when
no WSL distribution is installed.

For the first setup in another checkout, copy the template before starting:

```powershell
Copy-Item .env.example .env
```

macOS/Linux equivalent:

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```

Useful lifecycle commands:

```powershell
docker compose logs -f api
docker compose restart api
docker compose down
```

`docker compose down` stops and removes containers but preserves the named
volumes. **`docker compose down --volumes` permanently deletes the local
PostgreSQL database, MinIO objects, and Qdrant data.**

## Environment file

Compose reads `.env` for interpolation and passes the relevant settings to the
API container. Within Docker, services use their Compose hostnames (for example
`postgres`, `minio`, and `kafka`). `MINIO_PUBLIC_ENDPOINT` is intentionally
different: the API returns presigned URLs for the host browser/client to access
at `localhost:9000`.

| Variable | Local value | Purpose |
|---|---|---|
| `POSTGRES_DB` | `clusterflow` | Database name |
| `POSTGRES_USER` | `clusterflow` | Database user |
| `POSTGRES_PASSWORD` | `clusterflow-dev-password` | Local database password |
| `POSTGRES_HOST` / `POSTGRES_PORT` | `postgres` / `5432` | Database service address |
| `DATABASE_URL` | `postgresql+asyncpg://...@postgres:5432/clusterflow` | Async SQLAlchemy connection string |
| `MINIO_ENDPOINT` | `minio:9000` | MinIO address from inside Docker |
| `MINIO_ACCESS_KEY` / `MINIO_SECRET_KEY` | `clusterflow` / `clusterflow-dev-secret` | Local MinIO credentials |
| `MINIO_BUCKET` | `images` | Bucket for uploaded images |
| `MINIO_REGION` | `us-east-1` | S3 signing and bucket region |
| `MINIO_SECURE` | `false` | Use HTTPS to connect to MinIO |
| `MINIO_PUBLIC_ENDPOINT` | `http://localhost:9000` | Host-accessible endpoint for presigned URLs |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka address from inside Docker |
| `KAFKA_TOPIC` | `images` | Image-processing topic |
| `KAFKA_RETRIES` | `5` | Kafka producer retry attempts |
| `KAFKA_RETRY_BACKOFF_SECONDS` | `0.5` | Base delay between producer retries |
| `QDRANT_URL` | `http://qdrant:6333` | Qdrant REST API address |
| `VECTOR_STORE` | `stub` | `stub` or `qdrant` result lookup |
| `API_HOST` / `API_PORT` | `0.0.0.0` / `8000` | API bind address and port |
| `MAX_UPLOAD_SIZE_MB` | `10` | Maximum input size per image |
| `CORS_ORIGINS` | `*` | Comma-separated allowed browser origins |
| `LOG_LEVEL` | `INFO` | API log level |

These are **demo-only development credentials**. Change them before sharing the
stack beyond a trusted local machine or using it for anything sensitive. Keep
`.env` private; only commit `.env.example`.

## Services and ports

| Service | Host address | Notes |
|---|---|---|
| FastAPI / OpenAPI | http://localhost:8000 / http://localhost:8000/docs | Uploads, jobs, results, metrics |
| Liveness / readiness / metrics | `/health` / `/ready` / `/metrics` | Health and Prometheus endpoints |
| Kafka | `localhost:29092` | Host listener; containers connect to `kafka:9092` |
| MinIO API / console | http://localhost:9000 / http://localhost:9001 | S3-compatible storage |
| PostgreSQL | `localhost:5432` | Database `clusterflow` |
| Qdrant REST / gRPC | `localhost:6333` / `localhost:6334` | Vector database |

The Compose stack uses a named `clusterflow` network and named volumes
`postgres_data`, `minio_data`, and `qdrant_data`. Kafka runs single-node KRaft;
`kafka-init` creates the `images` topic with 8 partitions. `minio-init` creates
the configured bucket. PostgreSQL mounts `sql/init.sql`, which is applied only
when the data volume is initialized for the first time.

### MinIO image note

Docker Hub would not provide the originally configured MinIO images in this
environment. To make Compose runnable, the MinIO services use the pinned
archived `bitnamilegacy/minio` and `bitnamilegacy/minio-client` images. These
frozen legacy images are for local development/demo use only—not production.
The API uses the S3-compatible MinIO interface and can be configured for a
maintained compatible service.

Qdrant fallback lookups can be enabled with `VECTOR_STORE=qdrant`; the worker
or M2 integration must create and populate the `embeddings` collection first.
The default `stub` vector store is in-memory and resets when its process exits.

## API usage

Create a job:

```powershell
$jobBodyFile = Join-Path $env:TEMP 'clusterflow-job.json'
[System.IO.File]::WriteAllText(
  $jobBodyFile,
  '{"name":"demo-dataset"}',
  (New-Object System.Text.UTF8Encoding($false))
)
curl.exe -X POST http://localhost:8000/jobs `
  -H "Content-Type: application/json" `
  --data-binary "@$jobBodyFile"
Remove-Item $jobBodyFile
```

Upload multiple images to an existing job (`files` is the multipart field):

```powershell
curl.exe -X POST http://localhost:8000/jobs/JOB_UUID/images `
  -F "files=@C:\path\to\sample_00.jpg" `
  -F "files=@C:\path\to\sample_01.jpg"
```

Single-image convenience upload creates a job if `job_id` is omitted:

```powershell
curl.exe -X POST http://localhost:8000/upload `
  -F "file=@C:\path\to\sample_00.jpg"
```

Check job progress, images, and image metadata:

```powershell
curl.exe http://localhost:8000/jobs/JOB_UUID
curl.exe "http://localhost:8000/jobs/JOB_UUID/images?status=queued&limit=100"
curl.exe http://localhost:8000/images/IMAGE_UUID
```

Download an image (follows the redirect to its presigned MinIO URL):

```powershell
curl.exe -L http://localhost:8000/images/IMAGE_UUID/file -o image.jpg
```

Fetch cluster results after processing completes:

```powershell
curl.exe http://localhost:8000/jobs/JOB_UUID/results
```

### Endpoint reference

| Method and path | Description |
|---|---|
| `POST /jobs` | Create a job with optional `name` |
| `GET /jobs` | List jobs (`offset`, `limit`) |
| `GET /jobs/{job_id}` | Get counts, queued images, and completion percentage |
| `POST /jobs/{job_id}/images` | Upload several images as `files`; returns successful IDs and per-file failures |
| `GET /jobs/{job_id}/images` | List job images (`offset`, `limit`, optional `status`) |
| `GET /jobs/{job_id}/results` | Get cluster groups and presigned image URLs; returns 409 until job status is `completed` |
| `POST /upload` | Convenience endpoint for one `file`; creates a job unless `job_id` is provided |
| `GET /images/{image_id}` | Get image metadata |
| `GET /images/{image_id}/file` | Redirect to a presigned MinIO download URL |
| `PATCH /internal/images/{image_id}/status` | Worker alternative to direct database updates |
| `GET /health` | Liveness check |
| `GET /ready` | Checks PostgreSQL, MinIO, and Kafka |
| `GET /metrics` | Prometheus API metrics |

Accepted inputs are JPEG, PNG, and WebP. The API decodes and re-encodes each
accepted image as JPEG at `images/{job_id}/{image_id}.jpg`. The default limit is
10 MB per input image; change `MAX_UPLOAD_SIZE_MB` in `.env` to adjust it.
Multi-image uploads report per-file errors; HTTP 207 means some files failed
while others were accepted.

## Integration contracts

Kafka topic `images` carries one JSON message for each stored, queued image:

```json
{"job_id":"<uuid>","image_id":"<uuid>","minio_key":"images/<job_id>/<image_id>.jpg"}
```

`contracts/messages.py` defines this Pydantic message and `TOPIC`. Host
producers use `localhost:29092`; containers use `kafka:9092`.
`contracts/ml.py` provides `embed(image_bytes, model_name=None)`,
`preprocess_image`, `perceptual_hash`, `image_sha256`, `is_exact_duplicate`, and
`is_near_duplicate`. `embed` returns a normalized 512-dimensional vector and
a 64-bit DCT perceptual hash. It uses CLIP by default; set `ML_MODEL=mobilenet`
to use pretrained MobileNetV3-Small.
Exact duplicates are compared by SHA-256 of the original bytes; near-duplicate
checks compare perceptual-hash Hamming distance.
Model loading is lazy and downloads pretrained weights on first use. Install
the optional model dependencies with
`python -m pip install -r requirements-ml.txt`. Both models return vectors
sized for the existing Qdrant contract; MobileNet's pooled feature vector is
adaptively pooled to 512 dimensions. `cluster(vectors)` remains a placeholder.
`contracts/vector_store.py` implements an in-memory Qdrant-compatible
contract with `store_embedding`, `search`, and `get_job_points(job_id)`.

### ML and load benchmarks

Compare embedding throughput and pairwise
duplicate-detection precision, recall, F1, and accuracy:

```powershell
python scripts/benchmark_models.py --scenes 6 --output ml-benchmark.json
```

The model benchmark requires the optional ML dependencies and pretrained
weights. Its results are measured on the synthetic set and should not be
treated as production-quality thresholds.

With the API and its dependencies running, measure upload API concurrency:

```powershell
python scripts/make_sample_images.py
python scripts/benchmark_api.py --base-url http://localhost:8000 `
  --image-dir sample_images --workers 1 2 4 8 --output upload-benchmark.json
```

This sends five uploads per client by default and reports request throughput
and latency. It benchmarks concurrent API uploads, **not** image-processing
worker throughput: the M4 worker service is still a placeholder, so the
1/2/4/8 processing-worker comparison must be rerun when that service is
available. Benchmark JSON files are generated locally and are not committed.

The shared Qdrant collection is named `embeddings`, uses cosine distance, and
stores payload keys `image_id`, `job_id`, `cluster_id`, and `minio_key`.

## PostgreSQL contract for workers

`sql/init.sql` and `api/app/models.py` define:

- `jobs(job_id, name, status, total_images, processed_images, failed_images,
  created_at, updated_at, completed_at)`. Job status is `created`, `processing`,
  `clustering`, `completed`, or `failed`.
- `images(image_id, job_id, filename, content_type, size_bytes, minio_key,
  status, phash, cluster_id, error, retries, created_at, processed_at)`. Image
  status is `uploaded`, `queued`, `processing`, `processed`, or `failed`.
- Indexes on `images(job_id)` and `images(status)`.

Workers may update rows directly or call
`PATCH /internal/images/{image_id}/status` with `status`, `phash`, `cluster_id`,
and `error`. When updating PostgreSQL directly, workers must keep
`processed_images` and `failed_images` consistent with image states and set the
job status when processing is complete.

## Worker scaling

The `worker` Compose service is intentionally commented out until M4 supplies
the image and command. Once the service is enabled, do not set `container_name`;
workers can then be scaled, for example:

```powershell
docker compose up -d --build --scale worker=4
```

The topic already has 8 partitions, supporting the planned 1, 2, 4, and 8
worker comparisons once a worker service is added.

## Tests and smoke test

Run the API tests from the project directory:

```powershell
python -m pip install -r api/requirements.txt
python -m pytest api/tests -q
python scripts/make_sample_images.py
```

The end-to-end smoke script is Bash-based. Run it from Git Bash, WSL, or
macOS/Linux after starting the stack:

```bash
bash scripts/smoke_test.sh
```

The script generates sample JPEGs if needed, creates a job, uploads the sample
set, polls for completion, and fetches results. A worker consumer must be
running to complete that job; without one, the script exits after its timeout.
Set `SMOKE_TIMEOUT_SECONDS`, `API_URL`, or `SAMPLE_DIR` to override defaults.

On Windows without a worker, use PowerShell and `curl.exe` for the HTTP smoke
steps. Once the upload response contains `image_ids`, a worker would normally
mark each image processed. For an API-only demo, send a status update for each
image using `PATCH /internal/images/{image_id}/status`, then poll the job and
fetch results:

```powershell
$jobBodyFile = Join-Path $env:TEMP "clusterflow-smoke-job-$PID.json"
$statusBodyFile = Join-Path $env:TEMP "clusterflow-smoke-status-$PID.json"
[System.IO.File]::WriteAllText(
  $jobBodyFile,
  '{"name":"windows-smoke-test"}',
  (New-Object System.Text.UTF8Encoding($false))
)
[System.IO.File]::WriteAllText(
  $statusBodyFile,
  '{"status":"processed","cluster_id":0}',
  (New-Object System.Text.UTF8Encoding($false))
)
$job = curl.exe -fsS -X POST http://localhost:8000/jobs `
  -H "Content-Type: application/json" --data-binary "@$jobBodyFile" |
  ConvertFrom-Json
Remove-Item $jobBodyFile
$uploadArgs = @()
Get-ChildItem .\sample_images\*.jpg | ForEach-Object {
  $uploadArgs += @("-F", "files=@$($_.FullName)")
}
$uploaded = curl.exe -fsS -X POST `
  "http://localhost:8000/jobs/$($job.job_id)/images" @uploadArgs |
  ConvertFrom-Json
foreach ($imageId in $uploaded.image_ids) {
  curl.exe -fsS -X PATCH `
    "http://localhost:8000/internal/images/$imageId/status" `
    -H "Content-Type: application/json" `
    --data-binary "@$statusBodyFile" | Out-Null
}
Remove-Item $statusBodyFile
curl.exe -fsS "http://localhost:8000/jobs/$($job.job_id)"
curl.exe -fsS "http://localhost:8000/jobs/$($job.job_id)/results"
```

The status update in this example simulates the worker's completion callback; it
does not run image processing or clustering.

## Similarity search, clustering, and results UI (Member 2)

Member 2's similarity search, DBSCAN clustering, Silhouette Score evaluation, and
Streamlit results interface live in:

- `contracts/clustering.py` — `cosine_similarity`, `cosine_distance`,
  `cluster_embeddings` (scikit-learn DBSCAN with `metric="cosine"`, `eps=0.25`,
  `min_samples=2`), `evaluate_silhouette` (scikit-learn Silhouette Score excluding
  `-1` noise/outliers by default, returning `None` when undefined),
  `summarize_clustering`, and `group_by_cluster`.
- `contracts/ml.py` — preserves `embed(image_bytes)` and delegates `cluster(...)`
  to `contracts/clustering.py`.
- `contracts/vector_store.py` — lazy-connecting `QdrantVectorStore` and shared
  `store_embedding`, `search` (with optional `job_id` filter), `get_job_points`
  (cursor-paginated past 1,000 records), `update_cluster_ids`, and job-scoped
  `cluster_job`. Uses `VECTOR_STORE` (`stub` or `qdrant`) and `QDRANT_URL`
  (`http://qdrant:6333` in Docker, `http://localhost:6333` on the host). Non-UUID
  `image_id`s are deterministically mapped to UUIDv5 Qdrant point IDs while
  preserving the original `image_id` in the payload.
- `ui/app.py` and `ui/data.py` — Streamlit UI displaying real API jobs, cluster
  assignments, cluster sizes, `-1` outliers, Silhouette Score, and Qdrant cosine
  similarity search.
- `requirements-clustering.txt` — dependencies for clustering, Qdrant search,
  and the Streamlit UI.

Run the Streamlit Results UI from `cc-ml` (with Docker services running):

```powershell
.\.venv\Scripts\python.exe -m streamlit run ui/app.py
```

Run the Member 2 unit tests and API tests:

```powershell
.\.venv\Scripts\python.exe -m pytest tests api/tests -q
.\.venv\Scripts\python.exe -m pip check
```
# asdfg
