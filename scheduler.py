import argparse
import json
import time

from dotenv import load_dotenv

load_dotenv()

from app import create_app  # noqa: E402
from app.reconciler import reconcile_deliveries  # noqa: E402


def run_once(app) -> dict:
    with app.app_context():
        return reconcile_deliveries(
            limit=app.config["RECONCILE_BATCH_SIZE"],
            enqueue=True,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Recover due webhook deliveries.")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run one reconciliation pass and exit (suitable for cron).",
    )
    args = parser.parse_args()

    app = create_app()
    interval = app.config["SCHEDULER_POLL_SECONDS"]

    if args.once:
        stats = run_once(app)
        app.logger.info(
            "scheduler_once_completed",
            extra={"event": "scheduler_once_completed", **stats},
        )
        print(json.dumps(stats))
        return

    app.logger.info(
        "scheduler_started",
        extra={"event": "scheduler_started", "interval": interval},
    )
    while True:
        try:
            stats = run_once(app)
            app.logger.info(
                "scheduler_pass_completed",
                extra={"event": "scheduler_pass_completed", **stats},
            )
        except Exception:
            app.logger.exception(
                "scheduler_pass_failed",
                extra={"event": "scheduler_pass_failed"},
            )
        time.sleep(interval)


if __name__ == "__main__":
    main()
