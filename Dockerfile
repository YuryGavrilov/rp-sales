FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY shared/ ./shared/

FROM base AS api
COPY service-a/requirements.txt ./api-requirements.txt
RUN python -m pip install --no-cache-dir -r api-requirements.txt
COPY service-a/main.py ./main.py
CMD ["python", "-m", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]

FROM base AS worker
COPY service-b/worker.py ./worker.py
CMD ["python", "worker.py"]
