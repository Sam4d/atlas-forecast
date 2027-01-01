FROM python:3.13-slim
WORKDIR /app
COPY requirements-platform.txt .
RUN pip install --no-cache-dir -r requirements-platform.txt
COPY monitoring/exporter.py .
USER 65534
CMD ["python","exporter.py"]
