import json

import click
from flask import current_app
from sqlalchemy import select

from app.extensions import db
from app.models import Destination
from app.url_safety import safe_display_url, validate_destination_url


def register_cli(app) -> None:
    @app.cli.group("relay")
    def relay_cli():
        """Operational commands for the relay."""

    @relay_cli.command("add-destination")
    @click.argument("source")
    @click.argument("url")
    @click.option(
        "--secret",
        envvar="WEBHOOK_SECRET",
        prompt=True,
        hide_input=True,
        help="Inbound GitHub HMAC secret (never displayed).",
    )
    def add_destination(source: str, url: str, secret: str):
        """Create or update a destination for SOURCE."""
        if not secret:
            raise click.ClickException("a non-empty inbound secret is required")
        try:
            validate_destination_url(
                url,
                allow_private=current_app.config["ALLOW_PRIVATE_DESTINATIONS"],
                require_https=current_app.config["REQUIRE_HTTPS_DESTINATIONS"],
            )
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc

        destination = db.session.execute(
            select(Destination).where(Destination.source == source)
        ).scalar_one_or_none()
        if destination is None:
            destination = Destination(source=source, url=url, secret_token=secret)
            db.session.add(destination)
        else:
            destination.url = url
            destination.secret_token = secret
            destination.is_active = True
        db.session.commit()
        click.echo(f"destination {source} saved -> {safe_display_url(url)}")

    @relay_cli.command("list-destinations")
    def list_destinations():
        """List configured destinations without secrets."""
        destinations = db.session.execute(
            select(Destination).order_by(Destination.source)
        ).scalars()
        for destination in destinations:
            state = "active" if destination.is_active else "disabled"
            click.echo(
                f"{destination.source}\t{state}\t{safe_display_url(destination.url)}"
            )

    @relay_cli.command("reconcile")
    def reconcile():
        """Run one due-work reconciliation pass."""
        from app.reconciler import reconcile_deliveries

        click.echo(json.dumps(reconcile_deliveries()))

    @relay_cli.command("deliver")
    @click.argument("webhook_id", type=int)
    def deliver(webhook_id: int):
        """Synchronously run one delivery job (debugging helper)."""
        from app.jobs import deliver_webhook

        click.echo(json.dumps(deliver_webhook(webhook_id)))

    @relay_cli.command("make-due")
    @click.argument("webhook_id", type=int)
    def make_due(webhook_id: int):
        """Move the latest failed attempt's retry time to now (demo helper)."""
        from app.models import IncomingWebhook, RetryAttempt
        from app.queueing import enqueue_delivery
        from app.retry import utcnow

        webhook = db.session.get(IncomingWebhook, webhook_id)
        if webhook is None:
            raise click.ClickException("webhook not found")
        if webhook.status != "active":
            raise click.ClickException(f"webhook is {webhook.status}")
        attempt = db.session.execute(
            select(RetryAttempt)
            .where(
                RetryAttempt.incoming_webhook_id == webhook_id,
                RetryAttempt.cycle == webhook.cycle,
            )
            .order_by(RetryAttempt.attempt_number.desc())
            .limit(1)
        ).scalar_one_or_none()
        if attempt is None or attempt.status != "failed":
            raise click.ClickException("no failed attempt is waiting for a retry")
        attempt.next_retry_at = utcnow()
        db.session.commit()
        enqueue_delivery(webhook_id)
        click.echo(f"webhook {webhook_id} is due now")


    @relay_cli.command("disable-destination")
    @click.argument("source")
    def disable_destination(source: str):
        """Disable delivery for SOURCE without deleting history."""
        destination = db.session.execute(
            select(Destination).where(Destination.source == source)
        ).scalar_one_or_none()
        if destination is None:
            raise click.ClickException("destination not found")
        destination.is_active = False
        db.session.commit()
        click.echo(f"destination {source} disabled")
