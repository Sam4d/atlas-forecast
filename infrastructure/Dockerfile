FROM python:3.14-slim
WORKDIR /app
COPY requirements-platform.txt requirements.txt ./
RUN grep -E '^(numpy|duckdb|pyarrow)==' requirements.txt > runtime.txt && \
    grep -Ev '^(confluent-kafka|psycopg|httpx|httpcore)==' requirements-platform.txt >> runtime.txt && \
    pip install --no-cache-dir -r runtime.txt
COPY src/atlas ./src/atlas
COPY sql/counts.sql ./sql/
COPY configs/zones.json ./configs/
COPY data/manifest.json ./data/
ENV PYTHONPATH=src PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1
USER 65532
CMD ["python","-m","uvicorn","atlas.api:app","--host","0.0.0.0","--port","8000","--limit-concurrency","8"]
