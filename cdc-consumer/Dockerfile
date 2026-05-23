FROM python:3.11-slim

WORKDIR /app

COPY cdc-consumer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY cdc-consumer /app

CMD ["python", "-u", "consumer.py"]
