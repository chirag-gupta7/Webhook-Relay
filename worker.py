import os

from dotenv import load_dotenv

load_dotenv()

from redis import Redis  # noqa: E402
from rq import Queue, SimpleWorker, Worker  # noqa: E402

from app import create_app  # noqa: E402


def main() -> None:
    app = create_app()
    with app.app_context():
        # The worker blocks on Redis dequeue, so it must not use the short
        # socket timeout reserved for fail-fast ingestion paths.
        connection = Redis.from_url(
            app.config["REDIS_URL"],
            socket_connect_timeout=5,
            socket_timeout=None,
            health_check_interval=30,
        )
        queue = Queue(
            name=app.config["QUEUE_NAME"],
            connection=connection,
            default_timeout=60,
        )
        worker_class = SimpleWorker if os.name == "nt" else Worker
        worker = worker_class([queue], connection=connection)
        app.logger.info(
            "worker_started",
            extra={"event": "worker_started", "queue": queue.name},
        )
        worker.work()


if __name__ == "__main__":
    main()
