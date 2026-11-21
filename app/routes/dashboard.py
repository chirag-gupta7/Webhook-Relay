import json

from flask import (
    Blueprint,
    abort,
    current_app,
    flash,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from sqlalchemy import func, select

from app.auth import protect_csrf
from app.delivery import start_manual_retry
from app.extensions import db
from app.models import Destination, IncomingWebhook, ManualRetry, RetryAttempt
from app.retry import MAX_ATTEMPTS
from app.url_safety import safe_display_url

dashboard_bp = Blueprint("dashboard", __name__, url_prefix="/dashboard")
PAGE_SIZE = 20
VALID_STATUSES = {"active", "delivered", "dead_letter"}


@dashboard_bp.before_request
def _require_login():
    if not session.get("user"):
        return redirect(url_for("auth.login"))
    protect_csrf()


def _attempts_by_webhook(webhooks):
    ids = [webhook.id for webhook in webhooks]
    grouped = {webhook_id: [] for webhook_id in ids}
    if not ids:
        return grouped
    attempts = db.session.execute(
        select(RetryAttempt)
        .where(RetryAttempt.incoming_webhook_id.in_(ids))
        .order_by(
            RetryAttempt.incoming_webhook_id,
            RetryAttempt.cycle.desc(),
            RetryAttempt.attempt_number.desc(),
        )
    ).scalars()
    for attempt in attempts:
        grouped[attempt.incoming_webhook_id].append(attempt)
    current_cycle = {}
    for webhook_id, rows in grouped.items():
        if rows:
            current_cycle[webhook_id] = [
                attempt for attempt in rows if attempt.cycle == rows[0].cycle
            ]
        else:
            current_cycle[webhook_id] = []
    return current_cycle


def _paginated_webhooks(status=None, source=None):
    statement = select(IncomingWebhook).order_by(IncomingWebhook.received_at.desc())
    if status in VALID_STATUSES:
        statement = statement.where(IncomingWebhook.status == status)
    if source:
        statement = statement.where(IncomingWebhook.source == source)
    page = max(request.args.get("page", 1, type=int) or 1, 1)
    pagination = db.paginate(statement, page=page, per_page=PAGE_SIZE, error_out=False)
    attempts = _attempts_by_webhook(pagination.items)
    return pagination, attempts


def _sources():
    return list(
        db.session.execute(
            select(IncomingWebhook.source).distinct().order_by(IncomingWebhook.source)
        ).scalars()
    )


@dashboard_bp.get("/")
def overview():
    counts = dict(
        db.session.execute(
            select(IncomingWebhook.status, func.count(IncomingWebhook.id)).group_by(
                IncomingWebhook.status
            )
        ).all()
    )
    total = sum(counts.values())
    delivered = counts.get("delivered", 0)
    dead = counts.get("dead_letter", 0)
    completed = delivered + dead
    success_rate = (delivered / completed * 100) if completed else None

    recent = list(
        db.session.execute(
            select(IncomingWebhook)
            .order_by(IncomingWebhook.received_at.desc())
            .limit(8)
        ).scalars()
    )
    attempts = _attempts_by_webhook(recent)
    return render_template(
        "overview.html",
        counts=counts,
        total=total,
        success_rate=success_rate,
        recent=recent,
        attempts=attempts,
    )


@dashboard_bp.get("/webhooks")
def webhooks():
    status = request.args.get("status") or ""
    source = request.args.get("source") or ""
    pagination, attempts = _paginated_webhooks(status, source)
    return render_template(
        "webhooks.html",
        pagination=pagination,
        attempts=attempts,
        status=status,
        source=source,
        sources=_sources(),
    )


@dashboard_bp.get("/webhooks/<int:webhook_id>")
def webhook_detail(webhook_id):
    webhook = db.session.get(IncomingWebhook, webhook_id)
    if webhook is None:
        abort(404)
    destination = db.session.execute(
        select(Destination).where(Destination.source == webhook.source)
    ).scalar_one_or_none()
    attempts = list(
        db.session.execute(
            select(RetryAttempt)
            .where(RetryAttempt.incoming_webhook_id == webhook.id)
            .order_by(RetryAttempt.cycle, RetryAttempt.attempt_number)
        ).scalars()
    )
    latest_attempt = attempts[-1] if attempts else None
    audit = list(
        db.session.execute(
            select(ManualRetry)
            .where(ManualRetry.incoming_webhook_id == webhook.id)
            .order_by(ManualRetry.created_at.desc())
        ).scalars()
    )
    payload_size = len(json.dumps(webhook.payload))
    return render_template(
        "webhook_detail.html",
        webhook=webhook,
        destination=destination,
        destination_url=(
            safe_display_url(destination.url)
            if destination
            else "Destination has been removed"
        ),
        attempts=attempts,
        latest_attempt=latest_attempt,
        audit=audit,
        max_attempts=MAX_ATTEMPTS,
        payload_size=payload_size,
    )


@dashboard_bp.get("/dead-letters")
def dead_letters():
    pagination, attempts = _paginated_webhooks("dead_letter", request.args.get("source") or "")
    return render_template(
        "dead_letters.html",
        pagination=pagination,
        attempts=attempts,
        sources=_sources(),
        source=request.args.get("source") or "",
    )


@dashboard_bp.post("/webhooks/<int:webhook_id>/retry")
def retry_webhook(webhook_id):
    webhook = db.session.get(IncomingWebhook, webhook_id)
    if webhook is None:
        abort(404)

    result = start_manual_retry(webhook_id, session["user"][:150])
    current_app.logger.info(
        "manual_retry_requested",
        extra={
            "event": "manual_retry_requested",
            "webhook_id": webhook_id,
            "source": webhook.source,
            "delivery_id": webhook.source_id,
            "outcome": "started" if result.ok else "rejected",
            "cycle": result.cycle,
        },
    )
    flash(result.message, "success" if result.ok else "error")
    return redirect(url_for("dashboard.webhook_detail", webhook_id=webhook_id))
