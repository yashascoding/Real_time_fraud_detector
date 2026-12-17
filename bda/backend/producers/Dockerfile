FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir confluent-kafka==2.6.1 pandas==2.2.3 numpy==2.1.3
COPY . .

