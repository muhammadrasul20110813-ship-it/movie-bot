FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    DB_PATH=/data/bot.db

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bot.py .
RUN mkdir -p /data

EXPOSE 8000
CMD ["uvicorn", "bot:app", "--host", "0.0.0.0", "--port", "8000"]
