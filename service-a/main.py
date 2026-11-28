import logging
from contextlib import asynccontextmanager
from threading import Event, Lock, Thread
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, status
from pydantic import ValidationError

from shared.broker import BROKER_ERRORS, RESULTS, TASKS, open_channel, publish
from shared.messages import CreateJob, JobCompleted, SalesJob, SalesSummary


logger = logging.getLogger("uvicorn.error")
jobs: dict[UUID, SalesSummary | None] = {}
jobs_lock = Lock()


def listen_for_results(stop: Event) -> None:
    while not stop.is_set():
        try:
            with open_channel() as channel:
                channel.queue_declare(queue=RESULTS, durable=True)
                channel.basic_qos(prefetch_count=1)
                deliveries = channel.consume(RESULTS, auto_ack=False, inactivity_timeout=1)
                for method, _, body in deliveries:
                    if stop.is_set():
                        return
                    if method is None:
                        continue

                    try:
                        completed = JobCompleted.model_validate_json(body)
                    except ValidationError:
                        logger.warning("Invalid message in %s", RESULTS)
                        channel.basic_reject(method.delivery_tag, requeue=False)
                        continue

                    with jobs_lock:
                        if completed.id in jobs and jobs[completed.id] is None:
                            jobs[completed.id] = completed.result
                    channel.basic_ack(method.delivery_tag)
        except BROKER_ERRORS as error:
            logger.warning("Result listener lost its RabbitMQ connection: %s", error)
            stop.wait(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    stop = Event()
    listener = Thread(target=listen_for_results, args=(stop,), daemon=True)
    listener.start()
    try:
        yield
    finally:
        stop.set()
        listener.join(timeout=6)


app = FastAPI(title="Сводка по продажам", lifespan=lifespan)


@app.post("/jobs", status_code=status.HTTP_202_ACCEPTED)
def create_job(request: CreateJob):
    job = SalesJob(id=uuid4(), amounts=request.amounts)
    with jobs_lock:
        jobs[job.id] = None

    try:
        with open_channel() as channel:
            channel.queue_declare(queue=TASKS, durable=True)
            channel.confirm_delivery()
            publish(channel, TASKS, job)
    except BROKER_ERRORS as error:
        with jobs_lock:
            jobs.pop(job.id, None)
        logger.warning("Could not publish job %s: %s", job.id, error)
        raise HTTPException(status_code=503, detail="RabbitMQ unavailable") from error

    return {"id": job.id, "status": "ACCEPTED"}


@app.get("/jobs/{job_id}")
def get_job(job_id: UUID):
    with jobs_lock:
        if job_id not in jobs:
            raise HTTPException(status_code=404, detail="Job not found")
        result = jobs[job_id]

    if result is None:
        return {"id": job_id, "status": "ACCEPTED"}

    return {"id": job_id, "status": "DONE", "result": result}
