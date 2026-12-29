
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .
COPY bootstrap_state.py .
COPY backfill.py .

CMD ["python", "-u", "producer.py"]
