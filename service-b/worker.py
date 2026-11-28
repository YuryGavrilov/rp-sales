import logging
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from time import sleep

from pydantic import ValidationError

from shared.broker import BROKER_ERRORS, RESULTS, TASKS, open_channel, publish
from shared.messages import JobCompleted, SalesJob, SalesSummary


logger = logging.getLogger(__name__)


def handle_job(channel, method, _properties, body: bytes) -> None:
    try:
        job = SalesJob.model_validate_json(body)
    except ValidationError:
        logger.warning("Invalid message in %s", TASKS)
        channel.basic_reject(method.delivery_tag, requeue=False)
        return

    logger.info("Processing job %s (redelivered=%s)", job.id, method.redelivered)
    sleep(2.5)
    order_count = len(job.amounts)
    revenue = sum(job.amounts)
    average = (Decimal(revenue) / order_count).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )
    completed = JobCompleted(
        id=job.id,
        result=SalesSummary(
            orderCount=order_count, revenue=revenue, averageOrderValue=float(average)
        ),
        completedAt=datetime.now(timezone.utc),
    )

    publish(channel, RESULTS, completed)
    channel.basic_ack(method.delivery_tag)
    logger.info("Completed job %s", job.id)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    while True:
        try:
            with open_channel() as channel:
                channel.queue_declare(queue=TASKS, durable=True)
                channel.queue_declare(queue=RESULTS, durable=True)
                channel.confirm_delivery()
                channel.basic_qos(prefetch_count=1)
                channel.basic_consume(
                    queue=TASKS, on_message_callback=handle_job, auto_ack=False
                )
                logger.info("Waiting for jobs in %s", TASKS)
                channel.start_consuming()
        except BROKER_ERRORS as error:
            logger.warning("Worker lost its RabbitMQ connection: %s", error)
            sleep(2)


if __name__ == "__main__":
    main()
