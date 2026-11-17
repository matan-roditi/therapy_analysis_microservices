import os
from uuid import uuid4
from fastapi import FastAPI, UploadFile, File, HTTPException
import logging
from minio import Minio
from minio.error import S3Error
import pika
import json


# --- Logging setup ---

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)

logger = logging.getLogger("upload_service")

app = FastAPI()

# --- minio client setup ---

minio_client = Minio(
    os.getenv("MINIO_ENDPOINT", "minio:9000"),
    access_key=os.getenv("MINIO_ACCESS_KEY", "admin"),
    secret_key=os.getenv("MINIO_SECRET_KEY", "admin11223"),
    secure=False, 
)

VIDEOS_BUCKET = os.getenv("MINIO_BUCKET_VIDEOS", "videos")


def ensure_bucket_exists() -> None:
    found = minio_client.bucket_exists(VIDEOS_BUCKET)
    if not found:
        logger.info(f"Bucket '{VIDEOS_BUCKET}' not found. Creating it.")
        minio_client.make_bucket(VIDEOS_BUCKET)

# --- RabbitMQ setup ---


RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")
RABBITMQ_QUEUE = os.getenv("RABBITMQ_QUEUE", "video_uploaded")


def publish_video_uploaded_event(event: dict) -> None:
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
    )

    logger.info(
        f"Connecting to RabbitMQ at {RABBITMQ_HOST}:{RABBITMQ_PORT}, "
        f"queue={RABBITMQ_QUEUE}"
    )

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    # Ensure the queue exists (idempotent)
    channel.queue_declare(queue=RABBITMQ_QUEUE, durable=True)

    body = json.dumps(event).encode("utf-8")

    channel.basic_publish(
        exchange="",
        routing_key=RABBITMQ_QUEUE,
        body=body,
        properties=pika.BasicProperties(
            delivery_mode=2  # make message persistent
        ),
    )

    logger.info(f"Published event to RabbitMQ queue={RABBITMQ_QUEUE}: {event}")

    connection.close()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.on_event("startup")
def on_startup() -> None:
    ensure_bucket_exists()


@app.post("/upload")
def upload_video(file: UploadFile = File(...)):
    if not file.content_type or not file.content_type.startswith("video/"):
        raise HTTPException(status_code=400, detail="File must be a video")
    # Generate a unique session ID and object name
    session_id = str(uuid4())
    object_name = f"{session_id}_{file.filename}"
    file_size = file.size

    try:
        # stream the file to MinIO in 10MB parts instead of loading it into memory
        minio_client.put_object(
            bucket_name=VIDEOS_BUCKET,
            object_name=object_name,
            data=file.file,
            length=-1,
            part_size=10 * 1024 * 1024,
            content_type=file.content_type,
        )
        logger.info(
            f"Uploaded to MinIO: bucket={VIDEOS_BUCKET}, object_name={object_name}, "
            f"session_id={session_id}"
        )
    except S3Error as e:
        logger.error(
            f"Error uploading to MinIO for session_id={session_id}, "
            f"filename={file.filename}: {e}"
        )
        raise HTTPException(
            status_code=500,
            detail="Error uploading to storage",
        )
   
    event = {
        "event_type": "video_uploaded",
        "session_id": session_id,
        "bucket": VIDEOS_BUCKET,
        "object_name": object_name,
        "filename": file.filename,
        "content_type": file.content_type,
        "size_bytes": file_size,
    }

    try:
        publish_video_uploaded_event(event)
    except Exception as e:
        logger.error(
            f"Error publishing RabbitMQ event for session_id={session_id}, "
            f"filename={file.filename}: {e}"
        )
        raise HTTPException(
            status_code=500,
            detail="Error publishing event",
        )   

    return {
        "session_id": session_id,
        "bucket": VIDEOS_BUCKET,
        "object_name": object_name,
        "filename": file.filename,
        "content_type": file.content_type,
        "size_bytes": file_size,
        "message": "Video uploaded successfully and event published",
    }
