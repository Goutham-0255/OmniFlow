FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY seed_mysql.py stream_producer.py ./

CMD ["python", "seed_mysql.py"]
