import os
import logging
from typing import List, Dict, Any, Optional
import psycopg2
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

# --- Logging setup ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
logger = logging.getLogger("api_service")

# --- Postgres config ---
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "therapy_analysis")
POSTGRES_USER = os.getenv("POSTGRES_USER", "therapy")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "therapy_password")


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

# --- Pydantic models ---


class Utterance(BaseModel):
    speaker: Optional[str] = None
    role: Optional[str] = None
    text: Optional[str] = None
    topic: Optional[str] = None
    emotion: Optional[str] = None


class VideoAnalysisResponse(BaseModel):
    video_id: str
    therapist_speaker: Optional[str] = None
    patient_speaker: Optional[str] = None
    utterances: List[Utterance]


# --- FastAPI app ---

app = FastAPI(title="Therapy Analysis API")


# --- DB helper functions (skeletons) ---


def fetch_all_video_ids() -> List[str]:
    """
    Fetch all logical video IDs (session_id) from the database.
    """
    logger.info("Fetching all video IDs from the sessions table...")
    conn = None
    cur = None

    try:
        conn = get_pg_connection()
        cur = conn.cursor()
        cur.execute("SELECT session_id FROM sessions ORDER BY id;")
        rows = cur.fetchall()
        video_ids = [row[0] for row in rows]
        logger.info("Fetched %d video IDs.", len(video_ids))
        return video_ids

    except Exception:
        logger.exception("Failed to fetch video IDs from Postgres.")
        raise HTTPException(status_code=500, detail="Failed to fetch video list")

    finally:
        if cur:
            try:
                cur.close()
            except Exception:
                pass
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def fetch_video_analysis(video_id: str) -> VideoAnalysisResponse:
    """
    Fetch full analysis for a given video_id (session_id) from the DB.
    TODO:
      - Resolve numeric session PK from sessions table.
      - Fetch all utterances from utterances table for that session.
      - Infer therapist_speaker / patient_speaker from roles if needed.
    """
    logger.info("Fetching analysis for video_id=%s", video_id)

    conn = None
    cur = None

    try:
        conn = get_pg_connection()
        cur = conn.cursor()

        # Get session PK
        cur.execute(
            "SELECT id FROM sessions WHERE session_id = %s",
            (video_id,),
        )
        row = cur.fetchone()
        if not row:
            logger.warning("Session not found for video_id=%s", video_id)
            raise HTTPException(status_code=404, detail="Video not found")

        session_pk = row[0]

        # Get utterances
        cur.execute(
            """
            SELECT speaker_original, role, text, topic, emotion
            FROM utterances
            WHERE session_id = %s
            ORDER BY id;
            """,
            (session_pk,),
        )
        rows = cur.fetchall()

        utterances: List[Utterance] = [
            Utterance(
                speaker=r[0],
                role=r[1],
                text=r[2],
                topic=r[3],
                emotion=r[4],
            )
            for r in rows
        ]

        # Infer therapist_speaker / patient_speaker if possible
        therapist_speaker: Optional[str] = None
        patient_speaker: Optional[str] = None

        for u in utterances:
            if u.role == "therapist" and u.speaker and therapist_speaker is None:
                therapist_speaker = u.speaker
            if u.role == "patient" and u.speaker and patient_speaker is None:
                patient_speaker = u.speaker

        logger.info(
            "Fetched analysis for video_id=%s (utterances=%d, therapist=%s, patient=%s)",
            video_id,
            len(utterances),
            therapist_speaker,
            patient_speaker,
        )

        return VideoAnalysisResponse(
            video_id=video_id,
            therapist_speaker=therapist_speaker,
            patient_speaker=patient_speaker,
            utterances=utterances,
        )

    except HTTPException:
        # Re-raise HTTPException as-is (404 etc.)
        raise
    except Exception:
        logger.exception("Failed to fetch analysis for video_id=%s", video_id)
        raise HTTPException(status_code=500, detail="Failed to fetch video analysis")
    finally:
        try:
            if cur:
                cur.close()
        except Exception:
            pass
        try:
            if conn:
                conn.close()
        except Exception:
            pass


# --- API endpoints ---


@app.get("/videos", response_model=List[str])
def list_videos() -> List[str]:
    """
    Return the list of analyzed video IDs (session_id values).
    """
    return fetch_all_video_ids()


@app.get("/videos/{video_id}", response_model=VideoAnalysisResponse)
def get_video(video_id: str) -> VideoAnalysisResponse:
    """
    Return the analysis of a video by its ID (session_id).
    """
    return fetch_video_analysis(video_id)
