import os
import logging
import json
import sys
from typing import Any, Dict
import pika

# --- Logging setup ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
logger = logging.getLogger("analysis_service")

# --- RabbitMQ setup ---
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")
TRANSCRIPT_READY_QUEUE = os.getenv("TRANSCRIPT_READY_QUEUE", "transcript_ready")

# --- Redis config ---
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))

# --- Postgres config ---
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "therapy_analysis")
POSTGRES_USER = os.getenv("POSTGRES_USER", "therapy")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "therapy_password")

# --- LLM config ---
LLM_API_URL = os.getenv("LLM_API_URL", "")
LLM_API_KEY = os.getenv("LLM_API_KEY", "")
LLM_MODEL = os.getenv("LLM_MODEL", "gpt-4o-mini")


def process_transcript_message(message: Dict[str, Any]) -> None:
    """
    Baby-step version:
    - Validate event type.
    - Log basic info (session_id, transcript_id, number of utterances).
    """
    event_type = message.get("event_type")
    if event_type != "transcript_ready":
        logger.warning("Ignoring event_type=%s", event_type)
        return

    session_id = message.get("session_id")
    transcript_id = message.get("transcript_id")
    utterances = message.get("utterances") or []

    logger.info(
        "Processing transcript_ready: session_id=%s, transcript_id=%s, utterances_count=%d",
        session_id,
        transcript_id,
        len(utterances),
    )

    # For debugging, log the first few utterances (if any)
    for idx, utt in enumerate(utterances[:3]):
        logger.info(
            "Utterance[%d]: speaker=%s | text=%s",
            idx,
            utt.get("speaker"),
            utt.get("text"),
        )


def on_message(ch, method, properties, body: bytes) -> None:
    logger.info("Received message from queue '%s'", TRANSCRIPT_READY_QUEUE)

    try:
        message = json.loads(body.decode("utf-8"))
    except json.JSONDecodeError:
        logger.error("Failed to decode message as JSON: %s", body)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    logger.info("Message payload: %s", message)

    try:
        process_transcript_message(message)
    except Exception:
        logger.exception("Error while processing transcript message. NACKing.")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        return

    ch.basic_ack(delivery_tag=method.delivery_tag)
    logger.info("Message processed and ACKed.")


def start_consumer() -> None:
    logger.info(
        "Connecting to RabbitMQ at %s:%s, queue='%s'",
        RABBITMQ_HOST,
        RABBITMQ_PORT,
        TRANSCRIPT_READY_QUEUE,
    )

    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
    params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
    )

    connection = pika.BlockingConnection(params)
    channel = connection.channel()

    # Make sure the queue exists
    channel.queue_declare(queue=TRANSCRIPT_READY_QUEUE, durable=True)

    # Process one message at a time per consumer
    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(
        queue=TRANSCRIPT_READY_QUEUE,
        on_message_callback=on_message,
    )

    logger.info("Waiting for messages. Press CTRL+C to stop.")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        logger.info("Interrupted by user, stopping consumer...")
        channel.stop_consuming()
    finally:
        connection.close()
        logger.info("RabbitMQ connection closed.")


if __name__ == "__main__":
    logger.info("Starting analysis_service consumer process (baby step).")
    try:
        start_consumer()
    except Exception:
        logger.exception("Fatal error in analysis_service. Exiting.")
        sys.exit(1)