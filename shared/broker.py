import os
from contextlib import contextmanager, suppress

import pika
from pydantic import BaseModel


TASKS = "tasks"
RESULTS = "results"
BROKER_ERRORS = (pika.exceptions.AMQPError, OSError)


@contextmanager
def open_channel():
    credentials = pika.PlainCredentials(
        os.environ["RABBITMQ_USER"], os.environ["RABBITMQ_PASSWORD"]
    )
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=os.environ["RABBITMQ_HOST"],
            port=int(os.getenv("RABBITMQ_PORT", "5672")),
            credentials=credentials,
            socket_timeout=3,
            stack_timeout=5,
            blocked_connection_timeout=5,
        )
    )
    try:
        yield connection.channel()
    finally:
        # Сбой закрытия соединения не отменяет уже подтверждённую публикацию.
        with suppress(*BROKER_ERRORS):
            if connection.is_open:
                connection.close()


def publish(channel, queue: str, message: BaseModel) -> None:
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=message.model_dump_json().encode("utf-8"),
        properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
        mandatory=True,
    )
