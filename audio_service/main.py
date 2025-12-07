import os
import json
import logging
from minio import Minio
from minio.error import S3Error
import pika
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Dict
import sys

# --- Logging setup ---

logger = logging.getLogger("audio_service")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)

# --- RabbitMQ setup ---
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")
RABBITMQ_QUEUE = os.getenv("RABBITMQ_QUEUE", "video_uploaded")
AUDIO_READY_QUEUE = os.getenv("AUDIO_READY_QUEUE", "audio_ready")

# --- MinIO config ---
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "admin11223")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"

# Buckets
MINIO_VIDEOS_BUCKET = os.getenv("MINIO_VIDEOS_BUCKET", "videos")
MINIO_AUDIO_BUCKET = os.getenv("MINIO_AUDIO_BUCKET", "audio")

minio_client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=MINIO_SECURE,
)


def ensure_bucket(bucket_name: str) -> None:
    if not minio_client.bucket_exists(bucket_name):
        logger.info("Bucket '%s' not found. Creating it.", bucket_name)
        minio_client.make_bucket(bucket_name)


def publish_audio_ready_event(
    audio_bucket: str,
    audio_object_name: str,
    session_id: str | None,
) -> None:
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
    params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
    )

    connection = pika.BlockingConnection(params)
    channel = connection.channel()

    # Make sure the queue exists (idempotent)
    channel.queue_declare(queue=AUDIO_READY_QUEUE, durable=True)

    event = {
        "event_type": "audio_ready",
        "session_id": session_id,
        "bucket": audio_bucket,
        "object_name": audio_object_name,
    }

    body = json.dumps(event).encode("utf-8")

    channel.basic_publish(
        exchange="",
        routing_key=AUDIO_READY_QUEUE,
        body=body,
        properties=pika.BasicProperties(
            delivery_mode=2,  # persistent
        ),
    )

    logger.info(
        "Published audio_ready event to queue=%s | payload=%s",
        AUDIO_READY_QUEUE,
        event,
    )

    connection.close()


def extract_audio_to_mp3(input_video_path: str, output_mp3_path: str) -> None:
    """
    Uses ffmpeg to extract audio from a video file and save it as MP3.
    """
    cmd = [
        "ffmpeg",
        "-y",
        "-i",
        input_video_path,
        "-vn",
        "-acodec",
        "libmp3lame",
        "-q:a",
        "2",
        output_mp3_path,
    ]

    logger.info("Running ffmpeg: %s", " ".join(cmd))

    result = subprocess.run(
        cmd,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    logger.info("ffmpeg finished successfully.")
    logger.debug("ffmpeg stdout: %s", result.stdout.decode(errors="ignore"))
    logger.debug("ffmpeg stderr: %s", result.stderr.decode(errors="ignore"))


def process_video_message(message: Dict[str, Any]) -> None:
    """
    1. Validate event type.
    2. Download video from MinIO.
    3. Use ffmpeg to extract MP3.
    4. Upload MP3 to MinIO (audio bucket).
    """

    event_type = message.get("event_type")
    if event_type != "video_uploaded":
        logger.warning("Ignoring event with type '%s'", event_type)
        return

    video_bucket = message.get("bucket", MINIO_VIDEOS_BUCKET)
    video_object_name = message.get("object_name")
    session_id = message.get("session_id")

    if not video_object_name:
        logger.error("Missing 'object_name' in message: %s", message)
        raise ValueError("object_name is required in the event message")

    logger.info(
        "Processing video for session_id=%s | bucket=%s | object_name=%s",
        session_id,
        video_bucket,
        video_object_name,
    )

    # derive mp3 name from the video object name
    video_filename = Path(video_object_name).name
    base_name = Path(video_filename).stem
    audio_filename = f"{base_name}.mp3"
    audio_object_name = audio_filename

    with tempfile.TemporaryDirectory() as tmpdir:
        tmpdir_path = Path(tmpdir)
        local_video_path = tmpdir_path / video_filename
        local_audio_path = tmpdir_path / audio_filename

        # 1. Download video from MinIO
        try:
            logger.info("Downloading video from MinIO: bucket=%s, object=%s", video_bucket, video_object_name)
            minio_client.fget_object(
                video_bucket,
                video_object_name,
                str(local_video_path),
            )
        except S3Error as e:
            logger.error("Failed to download video from MinIO: bucket=%s, object=%s, error=%s", video_bucket, video_object_name, e)
            raise

        # 2. Extract mp3 using ffmpeg
        try:
            extract_audio_to_mp3(str(local_video_path), str(local_audio_path))
        except subprocess.CalledProcessError as e:
            logger.error("ffmpeg failed with return code %s", e.returncode)
            if e.stderr:
                logger.error("ffmpeg stderr: %s", e.stderr.decode(errors="ignore"))
            raise

        ensure_bucket(MINIO_AUDIO_BUCKET)

        # 4. Upload mp3 to MinIO
        try:
            logger.info(
                "Uploading mp3 to MinIO: bucket=%s, object=%s", MINIO_AUDIO_BUCKET, audio_object_name)
            minio_client.fput_object(
                MINIO_AUDIO_BUCKET,
                audio_object_name,
                str(local_audio_path),
                content_type="audio/mpeg",
            )
        except S3Error as e:
            logger.error("Failed to upload mp3 to MinIO: bucket=%s, object=%s, error=%s", MINIO_AUDIO_BUCKET, audio_object_name, e)
            raise

    logger.info(
        "Audio successfully generated for session_id=%s | bucket=%s | object=%s",
        session_id,
        MINIO_AUDIO_BUCKET,
        audio_object_name,
    )

    # Publish event for transcription_service
    publish_audio_ready_event(
        audio_bucket=MINIO_AUDIO_BUCKET,
        audio_object_name=audio_object_name,
        session_id=session_id,
    )


def on_message(ch, method, properties, body: bytes) -> None:
    """Callback for messages from RabbitMQ."""
    logger.info("Received message from queue '%s'", RABBITMQ_QUEUE)

    try:
        message = json.loads(body.decode("utf-8"))
    except json.JSONDecodeError:
        logger.error("Failed to decode message body as JSON: %s", body)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    logger.info("Message payload: %s", message)

    try:
        process_video_message(message)
    except Exception:
        logger.exception("Error while processing message. NACKing message.")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    ch.basic_ack(delivery_tag=method.delivery_tag)
    logger.info("Message processed successfully and ACKed.")


def start_consumer() -> None:
    """Connects to RabbitMQ and starts consuming messages."""
    logger.info(
        "Connecting to RabbitMQ at %s:%s, queue='%s'",
        RABBITMQ_HOST,
        RABBITMQ_PORT,
        RABBITMQ_QUEUE,
    )

    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
    params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
    )

    connection = pika.BlockingConnection(params)
    channel = connection.channel()

    # making sure that the queue exists
    channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True)

    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(
        queue=RABBITMQ_QUEUE,
        on_message_callback=on_message,
    )

    logger.info("Waiting for messages. To exit press CTRL+C")

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        logger.info("Interrupted by user, stopping consumer...")
        channel.stop_consuming()
    finally:
        connection.close()
        logger.info("RabbitMQ connection closed.")


if __name__ == "__main__":
    logger.info("Starting audio_service consumer process.")
    try:
        start_consumer()
    except Exception:
        logger.exception("Fatal error in audio_service. Exiting.")
        sys.exit(1)
