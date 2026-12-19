FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY featurelib featurelib
COPY generator generator
COPY stream stream
COPY scorer scorer
COPY sink sink
COPY training training
COPY flink_jobs flink_jobs
RUN pip install --no-cache-dir ".[stream]"
COPY config config
COPY schemas schemas
ENV PYTHONUNBUFFERED=1
