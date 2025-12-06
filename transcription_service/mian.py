import os
import logging
import tempfile
from minio import Minio
import pika
import requests
import json

# --- Logging setup ---
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("transcription_service")

# --- RabbitMQ setup ---
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")

AUDIO_READY_QUEUE = os.getenv("AUDIO_READY_QUEUE", "audio_ready")

# --- AssemblyAI config ---
ASSEMBLYAI_API_KEY = os.getenv("ASSEMBLYAI_API_KEY", "")
ASSEMBLYAI_BASE_URL = "https://api.assemblyai.com/v2"
ASSEMBLYAI_UPLOAD_URL = f"{ASSEMBLYAI_BASE_URL}/upload"
ASSEMBLYAI_TRANSCRIPT_URL = f"{ASSEMBLYAI_BASE_URL}/transcript"

# --- MinIO config ---
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "admin11223")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"


def get_minio_client() -> Minio:
    """
    Create and return a MinIO client.
    """
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_SECURE,
    )


def download_audio_from_minio(bucket: str, object_name: str) -> str:
    client = get_minio_client()
    tmp_dir = tempfile.gettempdir()
    local_path = os.path.join(tmp_dir, object_name)

    logger.info(
        "Downloading audio from MinIO: bucket=%s, object=%s → %s",
        bucket,
        object_name,
        local_path,
    )
    client.fget_object(bucket, object_name, local_path)

    return local_path


def assemblyai_upload_file(file_path: str) -> str:
    """
    Upload the audio file to AssemblyAI's /upload endpoint.
    Returns the 'upload_url' that can be used as audio_url in the transcript request.
    """
    if not ASSEMBLYAI_API_KEY:
        raise RuntimeError("ASSEMBLYAI_API_KEY is not set")

    headers = {"authorization": ASSEMBLYAI_API_KEY}

    def file_chunks(path, chunk_size: int = 5 * 1024 * 1024):
        with open(path, "rb") as f:
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                yield chunk

    logger.info("Uploading audio file to AssemblyAI: %s", file_path)
    response = requests.post(
        ASSEMBLYAI_UPLOAD_URL,
        headers=headers,
        data=file_chunks(file_path),
    )
    response.raise_for_status()

    upload_url = response.json()["upload_url"]
    logger.info("AssemblyAI upload_url: %s", upload_url)
    return upload_url


def main():
    # Create connection to RabbitMQ
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    # Make sure the queue exists
    channel.queue_declare(queue=AUDIO_READY_QUEUE, durable=True)

    logger.info(f"Connected to RabbitMQ at {RABBITMQ_HOST}:{RABBITMQ_PORT}")
    logger.info(f"Waiting for messages on queue '{AUDIO_READY_QUEUE}'...")

    # Define the callback function for messages
    def on_audio_ready(ch, method, properties, body: bytes):
        text = body.decode("utf-8", errors="replace")
        logger.info(f"Received message: {text}")

        payload = json.loads(text)

        bucket = payload["bucket"]
        object_name = payload["object_name"]
        logger.info(f"Processing audio: bucket={bucket}, object_name={object_name}")
        local_path = download_audio_from_minio(bucket, object_name)
        logger.info(f"Downloaded audio to: {local_path}")

        upload_url = assemblyai_upload_file(local_path)
        logger.info(f"Uploaded audio to AssemblyAI. upload_url={upload_url}")

        ch.basic_ack(delivery_tag=method.delivery_tag)

    # Start consuming messages
    channel.basic_consume(
        queue=AUDIO_READY_QUEUE,
        on_message_callback=on_audio_ready,
    )

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        logger.info("Stopping consumer...")
    finally:
        channel.close()
        connection.close()
        logger.info("Connection closed.")


if __name__ == "__main__":
    main()