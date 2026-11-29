
import asyncio
import io
import logging
import os
import signal
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError
from aiokafka.structs import OffsetAndMetadata, TopicPartition
from minio import Minio
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from PIL import Image as PILImage
from pydantic import ValidationError

from contracts.messages import ImageMessage
from contracts.ml import embed
from contracts.vector_store import QdrantVectorStore

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("clusterflow-worker")

IMAGES_PROCESSED_TOTAL = Counter(
    "images_processed_total",
    "Images successfully processed and persisted",
)
IMAGES_FAILED_TOTAL = Counter(
    "images_failed_total",
    "Images that reached a terminal processing failure",
)
IMAGE_RETRIES_TOTAL = Counter(
    "image_retries_total",
    "Image processing retries",
)
MESSAGES_DEAD_LETTERED_TOTAL = Counter(
    "messages_dead_lettered_total",
    "Malformed Kafka messages successfully sent to the dead-letter topic",
)
IMAGES_SKIPPED_TOTAL = Counter(
    "images_skipped_total",
    "Redelivered messages skipped because the image was already finished",
)
KAFKA_COMMIT_FAILURES_TOTAL = Counter(
    "kafka_commit_failures_total",
    "Kafka offset commits that failed (message will be redelivered)",
)
IMAGE_LATENCY_SECONDS = Histogram(
    "image_latency_seconds",
    "End-to-end image processing latency",
    buckets=(0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300),
)

_kafka_ready = False


class _MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/metrics":
            payload = generate_latest()
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if self.path == "/health":
            payload = b'{"status":"ok"}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if self.path == "/ready":
            status = 200 if _kafka_ready else 503
            payload = b'{"status":"ok"}' if _kafka_ready else b'{"status":"not_ready"}'
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return


def _start_http_server(port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(("0.0.0.0", port), _MetricsHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger.info("Health and metrics server listening on port %d", port)
    return server


def _build_minio_client() -> Minio:
    endpoint = os.getenv("MINIO_ENDPOINT", "minio:9000")
    return Minio(
        endpoint,
        access_key=os.getenv("MINIO_ACCESS_KEY", "clusterflow"),
        secret_key=os.getenv("MINIO_SECRET_KEY", "clusterflow-dev-secret"),
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
        region=os.getenv("MINIO_REGION", "us-east-1"),
    )


def _download_image(client: Minio, object_key: str) -> bytes:
    bucket = os.getenv("MINIO_BUCKET", "images")
    response = client.get_object(bucket, object_key)
    try:
        image_bytes = response.read()
        if not image_bytes:
            raise ValueError(f"MinIO object is empty: {object_key}")
        return image_bytes
    finally:
        response.close()
        response.release_conn()


async def _update_image_status(
    client: httpx.AsyncClient,
    api_base_url: str,
    image_id: str,
    payload: dict,
) -> None:
    response = await client.patch(
        f"{api_base_url.rstrip('/')}/internal/images/{image_id}/status",
        json=payload,
    )
    response.raise_for_status()


async def _process_image(
    message: ImageMessage,
    *,
    minio_client: Minio,
    vector_store: QdrantVectorStore,
    http_client: httpx.AsyncClient,
    api_base_url: str,
    max_attempts: int,
    retry_backoff: float,
) -> None:
    image_id = message.image_id

    # This must succeed before processing starts. If the API is unavailable,
    # leave the Kafka offset uncommitted and allow the message to be redelivered.
    await _update_image_status(
        http_client,
        api_base_url,
        image_id,
        {"status": "processing", "retries": 0, "error": None},
    )

    for attempt in range(1, max_attempts + 1):
        started = time.perf_counter()

        try:
            image_bytes = await asyncio.to_thread(
                _download_image,
                minio_client,
                message.minio_key,
            )

            embedding, phash = await asyncio.to_thread(embed, image_bytes)

            await asyncio.to_thread(
                vector_store.store_embedding,
                message.image_id,
                message.job_id,
                embedding,
                message.minio_key,
            )

        except Exception as exc:
            retries = attempt - 1
            logger.exception(
                "Image processing attempt failed: image_id=%s attempt=%d/%d",
                image_id,
                attempt,
                max_attempts,
            )

            if attempt < max_attempts:
                IMAGE_RETRIES_TOTAL.inc()
                await asyncio.sleep(retry_backoff * (2 ** (attempt - 1)))
                continue

            error_message = f"{type(exc).__name__}: {exc}"[:2000]

            # Only commit the Kafka offset if this terminal failure is
            # successfully persisted by the API.
            await _update_image_status(
                http_client,
                api_base_url,
                image_id,
                {
                    "status": "failed",
                    "error": error_message,
                    "retries": retries,
                },
            )

            IMAGES_FAILED_TOTAL.inc()
            IMAGE_LATENCY_SECONDS.observe(time.perf_counter() - started)

            logger.error(
                "Image permanently failed: image_id=%s retries=%d",
                image_id,
                retries,
            )
            return

        # Qdrant has the embedding. Now persist the successful status.
        # If this API call fails, do NOT commit the Kafka offset. Redelivery
        # will safely upsert the same Qdrant point again.
        await _update_image_status(
            http_client,
            api_base_url,
            image_id,
            {
                "status": "processed",
                "phash": phash,
                "retries": attempt - 1,
                "error": None,
            },
        )

        IMAGES_PROCESSED_TOTAL.inc()
        IMAGE_LATENCY_SECONDS.observe(time.perf_counter() - started)

        logger.info(
            "Image processed: image_id=%s job_id=%s embedding_dimensions=%d",
            image_id,
            message.job_id,
            len(embedding),
        )
        return


async def _send_to_dead_letter(
    producer: AIOKafkaProducer,
    topic: str,
    message,
    reason: str,
) -> None:
    await producer.send_and_wait(
        topic,
        message.value,
        headers=[
            ("source-topic", message.topic.encode("utf-8")),
            ("source-partition", str(message.partition).encode("utf-8")),
            ("source-offset", str(message.offset).encode("utf-8")),
            ("error", reason[:1000].encode("utf-8", errors="replace")),
        ],
    )

    MESSAGES_DEAD_LETTERED_TOTAL.inc()
    logger.error(
        "Malformed message sent to dead-letter topic: source=%s partition=%d offset=%d",
        message.topic,
        message.partition,
        message.offset,
    )


async def _commit_message(consumer: AIOKafkaConsumer, message) -> None:
    next_offset = message.offset + 1
    logger.info(
        "Committing offset: topic=%s partition=%d message_offset=%d next_offset=%d",
        message.topic,
        message.partition,
        message.offset,
        next_offset,
    )
    try:
        await consumer.commit(
            {
                TopicPartition(message.topic, message.partition): OffsetAndMetadata(
                    next_offset,
                    "",
                )
            }
        )
    except KafkaError as exc:
        # Typically a rebalance happened after processing finished. The message
        # will be redelivered and skipped/reprocessed idempotently. This must not
        # tear down the consumer, so it is handled separately from processing errors.
        KAFKA_COMMIT_FAILURES_TOTAL.inc()
        logger.warning(
            "Offset commit FAILED: topic=%s partition=%d message_offset=%d error=%s: %s",
            message.topic,
            message.partition,
            message.offset,
            type(exc).__name__,
            exc,
        )
        raise
    logger.info(
        "Offset committed: topic=%s partition=%d next_offset=%d",
        message.topic,
        message.partition,
        next_offset,
    )


def _warm_up_model() -> None:
    """Load the ML model and run one inference so the first real image is fast."""
    buffer = io.BytesIO()
    PILImage.new("RGB", (64, 64), (128, 128, 128)).save(buffer, format="JPEG")
    started = time.perf_counter()
    embedding, _ = embed(buffer.getvalue())
    logger.info(
        "Model warm-up complete in %.1fs (embedding_dimensions=%d)",
        time.perf_counter() - started,
        len(embedding),
    )


async def _get_image_status(
    client: httpx.AsyncClient, api_base_url: str, image_id: str
) -> str | None:
    try:
        response = await client.get(f"{api_base_url.rstrip('/')}/images/{image_id}")
        response.raise_for_status()
        return response.json().get("status")
    except httpx.HTTPError as exc:
        logger.warning("Could not read image status for %s (%s); processing anyway", image_id, exc)
        return None


async def consume_loop(stop_event: asyncio.Event) -> None:
    global _kafka_ready

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "images")
    group_id = os.getenv("KAFKA_GROUP_ID", "clusterflow-workers")
    dead_letter_topic = os.getenv("KAFKA_DEAD_LETTER_TOPIC", "images-dead-letter")

    api_base_url = os.getenv("API_BASE_URL", "http://api:8000")
    max_attempts = int(os.getenv("MAX_PROCESSING_ATTEMPTS", "3"))
    retry_backoff = float(os.getenv("RETRY_BACKOFF_SECONDS", "2"))

    if max_attempts < 1:
        raise ValueError("MAX_PROCESSING_ATTEMPTS must be at least 1")
    if retry_backoff < 0:
        raise ValueError("RETRY_BACKOFF_SECONDS cannot be negative")

    session_timeout_ms = int(os.getenv("KAFKA_SESSION_TIMEOUT_MS", "30000"))
    heartbeat_interval_ms = int(os.getenv("KAFKA_HEARTBEAT_INTERVAL_MS", "3000"))

    minio_client = _build_minio_client()
    vector_store = QdrantVectorStore(
        url=os.getenv("QDRANT_URL", "http://qdrant:6333"),
        timeout=30,
    )

    # Load the model BEFORE joining the consumer group. Loading CLIP inside the
    # group (on the first message) starves the event loop, so heartbeats are missed,
    # the session expires and Kafka rebalances.
    logger.info("Warming up ML model before joining the consumer group")
    await asyncio.to_thread(_warm_up_model)

    while not stop_event.is_set():
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=bootstrap,
            group_id=group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            max_poll_interval_ms=600000,
            session_timeout_ms=session_timeout_ms,
            heartbeat_interval_ms=heartbeat_interval_ms,
        )
        producer = AIOKafkaProducer(bootstrap_servers=bootstrap)

        try:
            await producer.start()
            await consumer.start()

            _kafka_ready = True
            logger.info(
                "Worker connected: kafka=%s topic=%s group=%s",
                bootstrap,
                topic,
                group_id,
            )

            async with httpx.AsyncClient(timeout=30.0) as http_client:
                while not stop_event.is_set():
                    try:
                        message = await asyncio.wait_for(
                            consumer.getone(),
                            timeout=1.0,
                        )
                    except asyncio.TimeoutError:
                        continue

                    try:
                        image_message = ImageMessage.model_validate_json(
                            message.value
                        )
                    except ValidationError as exc:
                        await _send_to_dead_letter(
                            producer,
                            dead_letter_topic,
                            message,
                            str(exc),
                        )
                        await _commit_message(consumer, message)
                        continue

                    logger.info(
                        "Received: partition=%d offset=%d image_id=%s",
                        message.partition,
                        message.offset,
                        image_message.image_id,
                    )

                    current_status = await _get_image_status(
                        http_client, api_base_url, image_message.image_id
                    )
                    if current_status in {"processed", "failed"}:
                        IMAGES_SKIPPED_TOTAL.inc()
                        logger.info(
                            "Skipping redelivered image_id=%s (already %s)",
                            image_message.image_id,
                            current_status,
                        )
                        await _commit_message(consumer, message)
                        continue

                    await _process_image(
                        image_message,
                        minio_client=minio_client,
                        vector_store=vector_store,
                        http_client=http_client,
                        api_base_url=api_base_url,
                        max_attempts=max_attempts,
                        retry_backoff=retry_backoff,
                    )

                    # Reached only after processed/failed status is persisted.
                    await _commit_message(consumer, message)

        except Exception as exc:
            _kafka_ready = False
            logger.exception("Worker loop failed; reconnecting in 5 seconds: %s", exc)
            await asyncio.sleep(5)

        finally:
            _kafka_ready = False

            try:
                await consumer.stop()
            except Exception:
                pass

            try:
                await producer.stop()
            except Exception:
                pass

    vector_store.close()


async def main() -> None:
    port = int(os.getenv("METRICS_PORT", "8001"))
    server = _start_http_server(port)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        await consume_loop(stop_event)
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    asyncio.run(main())
