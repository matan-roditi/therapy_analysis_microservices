# Therapy Analysis Microservices

An event-driven system that takes a recorded therapy session video and turns it into a structured analysis. It figures out which speaker is the therapist and which is the patient, and tags every utterance with a **topic** and an **emotion**.

The pipeline is split into five small Python services that communicate through RabbitMQ queues. Files are stored in MinIO, results in PostgreSQL, and LLM responses are cached in Redis. Every service is traced with Datadog APM.

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|POST /upload| upload[upload_service<br/>FastAPI :8000]
    upload -->|store video| minio[(MinIO)]
    upload -->|video_uploaded| q1[[RabbitMQ]]
    q1 --> audio[audio_service<br/>ffmpeg]
    audio -->|store mp3| minio
    audio -->|audio_ready| q2[[RabbitMQ]]
    q2 --> trans[transcription_service]
    trans <-->|speech-to-text<br/>+ speaker labels| aai{{AssemblyAI}}
    trans -->|transcript_ready| q3[[RabbitMQ]]
    q3 --> analysis[analysis_service]
    analysis <-->|cache| redis[(Redis)]
    analysis <-->|topic + emotion| gemini{{Gemini}}
    analysis -->|save| pg[(PostgreSQL)]
    pg --> api[api_service<br/>FastAPI :8001]
    api -->|GET /videos| client
```

### How a video flows through the system

1. **upload_service** receives a video and gives it a `session_id` (UUID). It streams the file to the MinIO `videos` bucket and publishes a `video_uploaded` event.
2. **audio_service** downloads the video, extracts the audio track to MP3 with `ffmpeg`, uploads it to the MinIO `audio` bucket and publishes `audio_ready`.
3. **transcription_service** sends the MP3 to AssemblyAI with speaker diarization turned on. It waits for the transcript and publishes `transcript_ready` with the list of utterances (`speaker`, `text`, `start`, `end`).
4. **analysis_service** sends the utterances to Gemini. Gemini decides which speaker is the therapist and labels each utterance with one topic and one emotion from fixed lists. The result is cached in Redis and saved to PostgreSQL.
5. **api_service** serves the stored analyses over HTTP.

The `session_id` created at upload follows the video through every step. It's also the `video_id` used by the API.

## Services

| Service | Type | Port | Responsibility |
|---|---|---|---|
| `upload_service` | FastAPI | 8000 | Accepts video uploads, stores them in MinIO, starts the pipeline |
| `audio_service` | RabbitMQ worker | – | Extracts MP3 audio from the video with ffmpeg |
| `transcription_service` | RabbitMQ worker | – | Transcribes the audio with speaker labels via AssemblyAI |
| `analysis_service` | RabbitMQ worker | – | Uses Gemini to label roles, topics and emotions, then saves the results |
| `api_service` | FastAPI | 8001 | Read-only API over the analysis results |

Infrastructure (all started by `docker-compose.yml`):

| Component | Image | Ports | Used for |
|---|---|---|---|
| RabbitMQ | `rabbitmq:3-management` | 5672, 15672 (UI) | Event queues between services |
| MinIO | `pgsty/minio` | 9000, 9001 (UI) | Storage for videos and audio files |
| Redis | `redis:7` | 6379 | Cache for LLM results (24h) |
| PostgreSQL | `postgres:16` | 5432 | Storage for analysis results |
| Datadog Agent | `gcr.io/datadoghq/agent` | 8126 | APM traces and logs |

> MinIO no longer publishes official Docker images, so the project uses `pgsty/minio`, a community build of the same server.

## Getting started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (Docker Compose v2)
- An [AssemblyAI](https://www.assemblyai.com/) API key
- A [Google Gemini](https://ai.google.dev/) API key
- A [Datadog](https://www.datadoghq.com/) API key (optional, only needed for monitoring)

### 1. Create a `.env` file

Create `.env` in the project root, next to `docker-compose.yml`. It's already in `.gitignore`, so it won't be committed.

```env
ASSEMBLYAI_API_KEY=your_assemblyai_key
GEMINI_API_KEY=your_gemini_key
GEMINI_MODEL=gemini-2.5-flash
GEMINI_API_URL=https://generativelanguage.googleapis.com/v1beta/models

DD_API_KEY=your_datadog_key
DD_SITE=datadoghq.com
```

`GEMINI_API_URL` must be set. If it's missing, Compose passes an empty value, which overrides the default in the code, and analysis fails.

### 2. Start everything

```bash
docker compose up --build
```

On the first start, the three workers may restart a few times while RabbitMQ is still booting. They have `restart: on-failure` set and connect once RabbitMQ is ready. Check that every container is up:

```bash
docker compose ps
```

### 3. Upload a video

Use the interactive docs at http://localhost:8000/docs, or curl:

```bash
curl -F "file=@path/to/session.mp4" http://localhost:8000/upload
```

Response:

```json
{
  "session_id": "b2845c8e-aa3d-4051-af97-d42c3f80f573",
  "bucket": "videos",
  "object_name": "b2845c8e-aa3d-4051-af97-d42c3f80f573_session.mp4",
  "filename": "session.mp4",
  "content_type": "video/mp4",
  "size_bytes": 25000000,
  "message": "Video uploaded successfully and event published"
}
```

To follow the video through the pipeline:

```bash
docker compose logs -f audio_service transcription_service analysis_service
```

### 4. Get the results

Once analysis_service logs `Saved analysis to DB`, the results are available:

```bash
curl http://localhost:8001/videos                 # list of analyzed video IDs
curl http://localhost:8001/videos/<session_id>    # full analysis of one video
```

Example response:

```json
{
  "video_id": "b2845c8e-aa3d-4051-af97-d42c3f80f573",
  "therapist_speaker": "A",
  "patient_speaker": "B",
  "utterances": [
    { "speaker": "A", "role": "therapist", "text": "How was your week?", "topic": "daily life", "emotion": "neutral" },
    { "speaker": "B", "role": "patient", "text": "Honestly, things with my mom have been hard.", "topic": "mother", "emotion": "sad" }
  ]
}
```

## API reference

### upload_service (http://localhost:8000)

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Health check, returns `{"status": "ok"}` |
| `POST` | `/upload` | Multipart upload (`file` field). Only `video/*` content types are accepted |

### api_service (http://localhost:8001)

| Method | Path | Description |
|---|---|---|
| `GET` | `/videos` | List of all analyzed video IDs |
| `GET` | `/videos/{video_id}` | Full analysis for one video, or `404` if not found |

Both services have interactive Swagger docs at `/docs`.

## Events

All queues are durable and all messages are persistent JSON.

| Queue | Producer → Consumer | Payload |
|---|---|---|
| `video_uploaded` | upload → audio | `event_type`, `session_id`, `bucket`, `object_name`, `filename`, `content_type`, `size_bytes` |
| `audio_ready` | audio → transcription | `event_type`, `session_id`, `bucket`, `object_name` |
| `transcript_ready` | transcription → analysis | `event_type`, `session_id`, `transcript_id`, `utterances[]` (`speaker`, `text`, `start`, `end`) |

Each worker processes one message at a time (`prefetch_count=1`). A message is acked only after it's fully processed. On any error it's nacked without requeue, so a bad message can't crash a worker in a loop.

transcription_service runs the long AssemblyAI wait in a background thread. This keeps the RabbitMQ connection's heartbeats going during transcriptions that take several minutes.

## Analysis labels

To make results comparable across utterances and sessions, the LLM has to choose from fixed lists, defined in `analysis_service/main.py`. Any label outside these lists is replaced with the default.

**Topics:** mother, father, siblings, children, family, romantic relationship, friendships, work, studies, finances, physical health, mental health, self esteem, childhood, trauma, loss and grief, substance use, sleep, future and goals, therapy process, daily life, other *(default)*

**Emotions:** happy, hopeful, relieved, grateful, calm, neutral *(default)*, confused, sad, lonely, anxious, fearful, angry, frustrated, guilty, ashamed

**Caching:** results are cached in Redis for 24 hours. The cache key is a SHA-256 hash of the utterances plus `PROMPT_VERSION`. Change `PROMPT_VERSION` whenever you edit the prompt or the label lists, so old cached results aren't reused.

## Database schema

analysis_service creates the tables on startup:

```sql
sessions (
    id          SERIAL PRIMARY KEY,
    session_id  VARCHAR(128) UNIQUE NOT NULL   -- the upload session_id / video_id
)

utterances (
    id                SERIAL PRIMARY KEY,
    session_id        INTEGER REFERENCES sessions(id) ON DELETE CASCADE,
    speaker_original  VARCHAR(64),   -- AssemblyAI label, e.g. "A"
    role              VARCHAR(16),   -- "therapist" or "patient"
    text              TEXT,
    topic             VARCHAR(64),
    emotion           VARCHAR(64)
)
```

## Monitoring

Every service is started with `ddtrace-run`, which automatically traces FastAPI requests, RabbitMQ (pika), PostgreSQL (psycopg2), Redis and outgoing HTTP calls (AssemblyAI and Gemini). Traces go to the Datadog agent container and show up in Datadog under **APM → Services**, tagged with `DD_SERVICE`, `DD_ENV` and `DD_VERSION`. Container logs are collected as well.

### Local dashboards

| URL | What | Login |
|---|---|---|
| http://localhost:8000/docs | Upload service Swagger UI | – |
| http://localhost:8001/docs | Analysis API Swagger UI | – |
| http://localhost:15672 | RabbitMQ management | `guest` / `guest` |
| http://localhost:9001 | MinIO console | `admin` / `admin11223` |

## Project structure

```
therapy_analysis_microservices/
├── docker-compose.yml        # all services + infrastructure
├── .env                      # API keys (not committed)
├── upload_service/
├── audio_service/
├── transcription_service/
├── analysis_service/
└── api_service/
```

Each service folder contains `main.py`, `requirements.txt`, a `Dockerfile` and a `.dockerignore`.

### Running a service outside Docker

For local development you can install the dependencies into a virtual environment:

```bash
python -m venv venv
venv\Scripts\activate            # Windows (cmd)
source venv/bin/activate         # macOS / Linux
pip install -r upload_service/requirements.txt
```

The services default to the Docker hostnames (`rabbitmq`, `minio`, `postgres`, `redis`). When running a service on your machine, point it at `localhost` through environment variables such as `RABBITMQ_HOST=localhost` and `MINIO_ENDPOINT=localhost:9000`.

## Known limitations

- **Privacy:** session audio is sent to AssemblyAI and the transcript is sent to Google Gemini. Both are third-party services, so don't use real patient recordings without proper consent and data agreements.
- **Development credentials:** the default passwords for RabbitMQ, MinIO and PostgreSQL are hard-coded in `docker-compose.yml` and are meant only for local development.
- **Reprocessing creates duplicates:** if the same session is analyzed twice, its utterances are inserted again.
- **Startup order:** the workers don't wait for RabbitMQ to be healthy and rely on restarts instead.
- **Unpinned dependencies:** `requirements.txt` files don't pin versions.
- **Temp files:** transcription_service doesn't delete the downloaded audio from its `/tmp` folder.
