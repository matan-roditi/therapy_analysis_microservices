import os
import logging
import tempfile
from minio import Minio
import pika
import requests
import json
import time
import threading
import functools

# --- Logging setup ---
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("transcription_service")

# --- RabbitMQ setup ---
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")

AUDIO_READY_QUEUE = os.getenv("AUDIO_READY_QUEUE", "audio_ready")
TRANSCRIPT_READY_QUEUE = os.getenv("TRANSCRIPT_READY_QUEUE", "transcript_ready")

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


def assemblyai_start_transcription(audio_url: str) -> str:
    """
    Start a transcription job at AssemblyAI with speaker diarization enabled.
    Returns the transcript ID.
    """
    headers = {
        "authorization": ASSEMBLYAI_API_KEY,
        "content-type": "application/json",
    }

    payload = {
        "audio_url": audio_url,
        "speaker_labels": True,  # <-- enables diarization!
    }

    logger.info("Starting AssemblyAI transcription with speaker diarization")
    response = requests.post(
        ASSEMBLYAI_TRANSCRIPT_URL,
        headers=headers,
        json=payload,
    )
    response.raise_for_status()

    transcript_id = response.json()["id"]
    logger.info(f"AssemblyAI transcription started. ID: {transcript_id}")
    return transcript_id


def assemblyai_wait_for_transcript(
    transcript_id: str,
    poll_interval: int = 5,
    timeout: int = 600,
) -> dict:
    """
    Poll AssemblyAI until transcription completes or timeout is reached.
    Returns the full JSON transcript result.
    Raises TimeoutError if it takes too long.
    """
    headers = {"authorization": ASSEMBLYAI_API_KEY}
    status_url = f"{ASSEMBLYAI_TRANSCRIPT_URL}/{transcript_id}"

    deadline = time.time() + timeout

    while time.time() < deadline:
        response = requests.get(status_url, headers=headers)
        response.raise_for_status()
        data = response.json()

        status = data.get("status")
        logger.info(f"Transcription status: {status}")

        if status == "completed":
            logger.info("Transcription done.")
            return data

        if status == "error":
            raise RuntimeError(f"AssemblyAI error: {data.get('error')}")

        time.sleep(poll_interval)

    raise TimeoutError(
        f"Timed out waiting for transcription {transcript_id} after {timeout} seconds"
    )


def publish_transcript_ready_event(
    session_id: str | None,
    transcript_id: str,
    utterances: list[dict],
) -> None:
    """
    Publish an event to RabbitMQ indicating that a transcript is ready
    for further analysis.
    """
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
    )

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    # Ensure the queue exists
    channel.queue_declare(queue=TRANSCRIPT_READY_QUEUE, durable=True)

    event = {
        "event_type": "transcript_ready",
        "session_id": session_id,
        "transcript_id": transcript_id,
        "utterances": [
            {
                "speaker": utt.get("speaker"),
                "text": utt.get("text"),
                "start": utt.get("start"),
                "end": utt.get("end"),
            }
            for utt in (utterances or [])
        ],
    }

    body = json.dumps(event).encode("utf-8")

    channel.basic_publish(
        exchange="",
        routing_key=TRANSCRIPT_READY_QUEUE,
        body=body,
        properties=pika.BasicProperties(delivery_mode=2),
    )

    logger.info(
        "Published transcript_ready event to queue=%s | payload=%s",
        TRANSCRIPT_READY_QUEUE,
        event,
    )

    connection.close()


def process_audio_message(body: bytes) -> None:
    """
    Full transcription flow for one audio_ready message.
    Raises on any failure so the caller can NACK the message.
    """
    text = body.decode("utf-8", errors="replace")
    logger.info(f"Received message: {text}")

    payload = json.loads(text)

    bucket = payload["bucket"]
    object_name = payload["object_name"]
    session_id = payload.get("session_id")

    logger.info(f"Processing audio: bucket={bucket}, object_name={object_name}")
    local_path = download_audio_from_minio(bucket, object_name)
    logger.info(f"Downloaded audio to: {local_path}")

    upload_url = assemblyai_upload_file(local_path)
    logger.info(f"Uploaded audio to AssemblyAI. upload_url={upload_url}")

    transcript_id = assemblyai_start_transcription(upload_url)
    logger.info(f"Transcription started. ID={transcript_id}")

    transcript_data = assemblyai_wait_for_transcript(transcript_id)

    full_text = transcript_data.get("text")
    logger.info(f"Transcription text: {full_text}")

    utterances = transcript_data.get("utterances") or []
    for utt in utterances:
        speaker = utt.get("speaker")
        segment = utt.get("text")
        logger.info(f"[Speaker {speaker}] {segment}")

    # if publishing fails, the exception goes up and the message is NACKed
    publish_transcript_ready_event(
        session_id=session_id,
        transcript_id=transcript_id,
        utterances=utterances,
    )


def ack_message(ch, delivery_tag: int) -> None:
    if ch.is_open:
        ch.basic_ack(delivery_tag=delivery_tag)
        logger.info("Message processed and ACKed.")
    else:
        logger.warning("Channel closed, could not ACK message (it will be redelivered).")


def nack_message(ch, delivery_tag: int) -> None:
    if ch.is_open:
        ch.basic_nack(delivery_tag=delivery_tag, requeue=False)
        logger.info("Message NACKed (not requeued).")
    else:
        logger.warning("Channel closed, could not NACK message (it will be redelivered).")


def handle_message_in_thread(connection, ch, delivery_tag: int, body: bytes) -> None:
    """
    Runs the slow transcription work in a worker thread, so the main thread
    keeps sending heartbeats to RabbitMQ. pika is not thread-safe, so the
    ACK/NACK is scheduled back on the connection's thread.
    """
    try:
        process_audio_message(body)
        callback = functools.partial(ack_message, ch, delivery_tag)
    except Exception:
        logger.exception("Error while processing audio message. NACKing.")
        callback = functools.partial(nack_message, ch, delivery_tag)

    connection.add_callback_threadsafe(callback)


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

    # Process one message at a time
    channel.basic_qos(prefetch_count=1)

    logger.info(f"Connected to RabbitMQ at {RABBITMQ_HOST}:{RABBITMQ_PORT}")
    logger.info(f"Waiting for messages on queue '{AUDIO_READY_QUEUE}'...")

    def on_audio_ready(ch, method, properties, body: bytes):
        worker = threading.Thread(
            target=handle_message_in_thread,
            args=(connection, ch, method.delivery_tag, body),
            daemon=True,
        )
        worker.start()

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
