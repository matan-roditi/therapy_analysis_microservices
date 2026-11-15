import os
import logging
import json
import sys
from typing import Any, Dict, List
import pika
import redis
import hashlib
import requests
import psycopg2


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
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
GEMINI_API_URL = os.getenv("GEMINI_API_URL", "https://generativelanguage.googleapis.com/v1beta/models")

# --- Predefined labels ---
# The LLM must pick from these lists so labels can be aggregated across
# utterances and sessions (e.g. "which topics make the patient feel bad").
TOPICS = [
    "mother",
    "father",
    "siblings",
    "children",
    "family",
    "romantic relationship",
    "friendships",
    "work",
    "studies",
    "finances",
    "physical health",
    "mental health",
    "self esteem",
    "childhood",
    "trauma",
    "loss and grief",
    "substance use",
    "sleep",
    "future and goals",
    "therapy process",
    "daily life",
    "other",
]
DEFAULT_TOPIC = "other"

EMOTIONS = [
    "happy",
    "hopeful",
    "relieved",
    "grateful",
    "calm",
    "neutral",
    "confused",
    "sad",
    "lonely",
    "anxious",
    "fearful",
    "angry",
    "frustrated",
    "guilty",
    "ashamed",
]
DEFAULT_EMOTION = "neutral"

# Bump this whenever the prompt or the label lists change, so old cached
# analyses (made with a different prompt) are not reused.
PROMPT_VERSION = "v2-fixed-labels"


def get_pg_connection():
    """
    Create and return a PostgreSQL connection.
    """
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def init_db() -> None:
    """
    Create basic tables if they don't exist.
    - sessions: one row per logical session_id
    - utterances: analyzed utterances linked to a session
    """
    conn = get_pg_connection()
    conn.autocommit = True
    cur = conn.cursor()

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS sessions (
            id SERIAL PRIMARY KEY,
            session_id VARCHAR(128) UNIQUE NOT NULL
        );
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS utterances (
            id SERIAL PRIMARY KEY,
            session_id INTEGER REFERENCES sessions(id) ON DELETE CASCADE,
            speaker_original VARCHAR(64),
            role VARCHAR(16),
            text TEXT,
            topic VARCHAR(64),
            emotion VARCHAR(64)
        );
        """
    )

    conn.close()
    logger.info("Database initialized (sessions, utterances).")


def save_analysis_to_db(session_id_str: str | None, analysis: Dict[str, Any]) -> None:
    """
    Save the analyzed utterances into Postgres for a given session.
    """
    if not session_id_str:
        logger.warning("No session_id provided, skipping DB save.")
        return

    conn = get_pg_connection()
    conn.autocommit = True
    cur = conn.cursor()

    # Insert session row if not exists
    cur.execute(
        """
        INSERT INTO sessions (session_id)
        VALUES (%s)
        ON CONFLICT (session_id) DO NOTHING
        """,
        (session_id_str,),
    )

    # Get session primary key
    cur.execute(
        "SELECT id FROM sessions WHERE session_id = %s",
        (session_id_str,),
    )
    row = cur.fetchone()
    if not row:
        logger.error("Failed to fetch session row for session_id=%s", session_id_str)
        conn.close()
        return

    session_pk = row[0]

    utterances = analysis.get("utterances", []) or []
    inserted_count = 0

    for u in utterances:
        cur.execute(
            """
            INSERT INTO utterances (
                session_id,
                speaker_original,
                role,
                text,
                topic,
                emotion
            ) VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                session_pk,
                u.get("speaker"),
                u.get("role"),
                u.get("text"),
                u.get("topic"),
                u.get("emotion"),
            ),
        )
        inserted_count += 1

    conn.close()
    logger.info(
        "Saved analysis to DB: session_id=%s, utterances_inserted=%d",
        session_id_str,
        inserted_count,
    )


def get_redis_client() -> redis.Redis:
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        db=REDIS_DB,
        decode_responses=True,
    )


def build_cache_key(session_id: str | None, utterances: List[Dict[str, Any]]) -> str:
    payload = {
        "prompt_version": PROMPT_VERSION,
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
    if not GEMINI_API_URL or not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_URL or GEMINI_API_KEY is not set")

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
        "   - topic: the main subject of the utterance. It MUST be exactly one of: "
        f"{', '.join(TOPICS)}. Use '{DEFAULT_TOPIC}' if none fits.\n"
        "   - emotion: the main emotional tone of the utterance. It MUST be exactly one of: "
        f"{', '.join(EMOTIONS)}. Use '{DEFAULT_EMOTION}' if no clear emotion is expressed.\n"
        "Do not invent new topic or emotion labels; copy them exactly as written above (lowercase).\n"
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

    url = f"{GEMINI_API_URL.rstrip('/')}/{GEMINI_MODEL}:generateContent"

    headers = {
        "Content-Type": "application/json",
        "x-goog-api-key": GEMINI_API_KEY,
    }

    # We send system instructions + user utterances as a single content
    body = {
        "contents": [
            {
                "parts": [
                    {"text": system_prompt},
                    {"text": json.dumps({"utterances": utterances_for_model})},
                ]
            }
        ]
    }

    logger.info("Calling Gemini LLM API for conversation analysis...")
    resp = requests.post(url, headers=headers, json=body, timeout=60)
    resp.raise_for_status()
    data = resp.json()

    try:
        candidates = data.get("candidates", [])
        if not candidates:
            raise ValueError("No candidates returned from Gemini API")

        content_text = candidates[0]["content"]["parts"][0]["text"]
        raw_text = content_text.strip()

        # handles cases where Gemini wraps JSON in ```json ... ``` fences
        if raw_text.startswith("```"):
            lines = raw_text.splitlines()
            # remove first line if it starts with ``` (or ```json)
            if lines and lines[0].startswith("```"):
                lines = lines[1:]
            # remove last line if it is just ```
            if lines and lines[-1].strip().startswith("```"):
                lines = lines[:-1]
            raw_text = "\n".join(lines).strip()

        analysis = json.loads(raw_text)
    except Exception as e:
        logger.error("Failed to parse JSON from Gemini response: %s", data)
        raise RuntimeError(f"Error parsing Gemini response: {e}") from e

    logger.info(
        "LLM analysis completed: therapist=%s, patient=%s, utterances=%d",
        analysis.get("therapist_speaker"),
        analysis.get("patient_speaker"),
        len(analysis.get("utterances", [])),
    )
    return analysis


def normalize_labels(analysis: Dict[str, Any]) -> None:
    """
    Make sure every utterance's topic/emotion is one of the predefined labels.
    The LLM usually follows the prompt, but anything outside the lists is
    replaced with the default label so it doesn't break aggregation.
    """
    topics = set(TOPICS)
    emotions = set(EMOTIONS)
    fixed_count = 0

    for u in analysis.get("utterances", []) or []:
        topic = str(u.get("topic") or "").strip().lower()
        emotion = str(u.get("emotion") or "").strip().lower()

        if topic not in topics:
            logger.warning("Unknown topic label '%s', replacing with '%s'", u.get("topic"), DEFAULT_TOPIC)
            topic = DEFAULT_TOPIC
            fixed_count += 1
        if emotion not in emotions:
            logger.warning("Unknown emotion label '%s', replacing with '%s'", u.get("emotion"), DEFAULT_EMOTION)
            emotion = DEFAULT_EMOTION
            fixed_count += 1

        u["topic"] = topic
        u["emotion"] = emotion

    if fixed_count:
        logger.info("Normalized %d out-of-list labels.", fixed_count)


def process_transcript_message(message: Dict[str, Any]) -> None:
    """
    Uses Redis cache + LLM to analyze the transcript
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

    # Build cache key and connect to Redis
    r = get_redis_client()
    cache_key = build_cache_key(session_id, utterances)

    cached = r.get(cache_key)
    if cached:
        logger.info("Cache hit for key=%s, skipping LLM call.", cache_key)
        analysis = json.loads(cached)
    else:
        logger.info("Cache miss for key=%s, calling LLM...", cache_key)
        analysis = call_llm_analysis(utterances)
        normalize_labels(analysis)
        r.set(cache_key, json.dumps(analysis), ex=60 * 60 * 24)  # 24 hours
        logger.info("Stored analysis in Redis under key=%s", cache_key)

    # Log summary of the analysis
    therapist = analysis.get("therapist_speaker")
    patient = analysis.get("patient_speaker")
    logger.info(
        "Analysis summary: therapist_speaker=%s, patient_speaker=%s",
        therapist,
        patient,
    )

    analyzed_utterances = analysis.get("utterances", [])
    for idx, u in enumerate(analyzed_utterances[:5]):
        logger.info(
            "Analyzed utterance[%d]: role=%s | topic=%s | emotion=%s | text=%s",
            idx,
            u.get("role"),
            u.get("topic"),
            u.get("emotion"),
            u.get("text"),
        )

    # Persist analysis to Postgres
    try:
        save_analysis_to_db(session_id, analysis)
    except Exception:
        logger.exception("Failed to save analysis to Postgres.")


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
    logger.info("Starting analysis_service consumer process (Redis + Gemini + Postgres).")
    try:
        init_db()
        start_consumer()
    except Exception:
        logger.exception("Fatal error in analysis_service. Exiting.")
        sys.exit(1)
