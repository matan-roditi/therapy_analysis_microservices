import os
import logging
from minio import Minio
import pika

# --- Logging setup ---
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("transcription_service")

# --- RabbitMQ setup ---
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")

AUDIO_READY_QUEUE = os.getenv("AUDIO_READY_QUEUE", "audio_ready")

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
        """
        This function runs every time a message is received on the queue.
        For now, we only log the message and ACK it.
        """
        text = body.decode("utf-8", errors="replace")
        logger.info(f"Received message: {text}")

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
