FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY static ./static

ENV CACHE_DIR=/var/lib/announcement-cache
RUN mkdir -p "$CACHE_DIR"

EXPOSE 8000

CMD ["python", "-m", "app.main"]
