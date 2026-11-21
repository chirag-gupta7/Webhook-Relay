FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN useradd --create-home --uid 10001 relay
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
RUN chown -R relay:relay /app
USER relay

EXPOSE 8000
CMD ["sh", "-c", "flask --app run db upgrade && gunicorn --workers 2 --bind 0.0.0.0:8000 run:runner"]
