import os
import logging
import json
import sys
from typing import Any, Dict, List
import pika
import redis
import hashlib
import requests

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


def get_redis_client() -> redis.Redis:
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        db=REDIS_DB,
        decode_responses=True,
    )


def build_cache_key(session_id: str | None, utterances: List[Dict[str, Any]]) -> str:
    payload = {
        "session_id": session_id,
        "utterances": utterances,
    }
    raw = json.dumps(payload, sort_keys=True)
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return f"analysis:{digest}"


def call_llm_analysis(utterances: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Call the LLM API to analyze the conversation:
    - decide which speaker is therapist/patient
    - tag each sentence with a topic + emotion

    Returns a Python dict parsed from the JSON response.
    """
    if not LLM_API_URL or not LLM_API_KEY:
        raise RuntimeError("LLM_API_URL or LLM_API_KEY is not set")

    # Compact list to send to model
    utterances_for_model = [
        {"speaker": u.get("speaker"), "text": u.get("text")}
        for u in utterances
    ]

    system_prompt = (
        "You are a clinical conversation analysis assistant. "
        "You receive a list of utterances from a therapy session with speakers labeled like 'A' and 'B', or similar like 'Speaker 1' and 'Speaker 2'.\n"
        "Your tasks:\n"
        "1. Decide which speaker is the therapist and which is the patient.\n"
        "2. For each utterance, assign:\n"
        "   - topic: a short label (1–3 words) that captures the main subject of the utterance. "
        "     Examples: 'mother', 'exams', 'relationship problems', 'work stress', 'self esteem'.\n"
        "   - emotion: a short label (1–2 words) that captures the main emotional tone. "
        "     Examples: 'happy', 'sad', 'anxious', 'angry', 'guilty', 'relieved', 'frustrated'.\n"
        "You may choose any reasonable topic and emotion words yourself, as long as they are concise and meaningful.\n"
        "Return ONLY valid JSON in this exact schema:\n"
        "{\n"
        '  \"therapist_speaker\": \"A or B\",\n'
        '  \"patient_speaker\": \"A or B\",\n'
        '  \"utterances\": [\n'
        "    {\n"
        '      \"speaker\": \"A or B\",\n'
        '      \"role\": \"therapist\" or \"patient\",\n'
        '      \"text\": \"the original utterance text\",\n'
        '      \"topic\": \"short_topic_label\",\n'
        '      \"emotion\": \"short_emotion_label\"\n'
        "    }\n"
        "  ]\n"
        "}"
    )

    headers = {
        "Authorization": f"Bearer {LLM_API_KEY}",
        "Content-Type": "application/json",
    }

    body = {
        "model": LLM_MODEL,
        "messages": [
            {"role": "system", "content": system_prompt},
            {
                "role": "user",
                "content": json.dumps({"utterances": utterances_for_model}),
            },
        ],
        "response_format": {"type": "json_object"},
    }

    logger.info("Calling LLM API for conversation analysis...")
    resp = requests.post(LLM_API_URL, headers=headers, json=body, timeout=60)
    resp.raise_for_status()
    data = resp.json()

    content = data["choices"][0]["message"]["content"]
    analysis = json.loads(content)
    logger.info(
        "LLM analysis completed: therapist=%s, patient=%s, utterances=%d",
        analysis.get("therapist_speaker"),
        analysis.get("patient_speaker"),
        len(analysis.get("utterances", [])),
    )
    return analysis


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
