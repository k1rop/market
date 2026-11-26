FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DATA_FILE=/data/bot_data.json

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY bot.py .
RUN mkdir -p /data

# BOT_TOKEN задаётся в панели хостинга как переменная окружения
CMD ["python", "bot.py"]
