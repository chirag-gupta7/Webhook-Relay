import logging
import os
import time

from flask import Flask, g, jsonify, redirect, render_template, request, session, url_for
from redis import Redis
from rq import Queue
from werkzeug.exceptions import HTTPException
from werkzeug.middleware.proxy_fix import ProxyFix

from app.auth import auth_bp, get_csrf_token
from app.cli import register_cli
from app.config import CONFIG_MAP, ProductionConfig, resolve_admin_password_hash
from app.extensions import db, migrate
from app.logging_config import configure_logging
from app.routes.dashboard import dashboard_bp
from app.routes.health import health_bp
from app.routes.webhooks import webhooks_bp

logger = logging.getLogger("webhook_relay.app")


def _json_error(message: str, status_code: int):
    return jsonify({"error": message}), status_code


def _wants_json_error() -> bool:
    return request.path.startswith(("/webhooks/", "/healthz", "/readyz", "/metrics"))


def create_app(config_name: str | None = None, overrides: dict | None = None) -> Flask:
    app = Flask(__name__)
    config_name = config_name or os.getenv("APP_ENV", "development")
    config_class = CONFIG_MAP.get(config_name)
    if config_class is None:
        raise ValueError(f"unknown APP_ENV: {config_name}")

    app.config.from_object(config_class)
    app.config["APP_ENV"] = config_name
    if overrides:
        app.config.update(overrides)

    configure_logging(app)
    resolve_admin_password_hash(app)

    if isinstance(config_class, type) and issubclass(config_class, ProductionConfig):
        if app.config.get("SECRET_KEY") in (None, "", "dev-only-change-me"):
            raise RuntimeError("SECRET_KEY must be set in production")
        if not app.config.get("ADMIN_PASSWORD_HASH"):
            raise RuntimeError("ADMIN_PASSWORD_HASH must be set in production")
        if app.config.get("ALLOW_PRIVATE_DESTINATIONS"):
            app.logger.warning(
                "private_destinations_allowed",
                extra={"event": "private_destinations_allowed"},
            )
        if not app.config.get("SESSION_COOKIE_SECURE"):
            raise RuntimeError("SESSION_COOKIE_SECURE must be true in production")

    db.init_app(app)
    migrate.init_app(app, db)

    redis_conn = Redis.from_url(
        app.config["REDIS_URL"],
        socket_connect_timeout=app.config["REDIS_CONNECT_TIMEOUT"],
        socket_timeout=app.config["REDIS_SOCKET_TIMEOUT"],
        health_check_interval=30,
    )
    app.extensions["redis"] = redis_conn
    app.extensions["delivery_queue"] = Queue(
        name=app.config["QUEUE_NAME"],
        connection=redis_conn,
        default_timeout=60,
    )

    hops = app.config["TRUST_PROXY_HOPS"]
    if hops > 0:
        app.wsgi_app = ProxyFix(
            app.wsgi_app, x_for=hops, x_proto=hops, x_host=hops, x_port=hops
        )

    app.register_blueprint(auth_bp)
    app.register_blueprint(dashboard_bp)
    app.register_blueprint(webhooks_bp)
    app.register_blueprint(health_bp)
    register_cli(app)

    app.config["STARTED_AT"] = time.time()

    @app.context_processor
    def inject_helpers():
        return {"csrf_token": get_csrf_token, "current_user": session.get("user")}

    @app.template_filter("utc")
    def format_utc(value):
        if value is None:
            return "—"
        return value.strftime("%Y-%m-%d %H:%M:%S UTC")

    @app.template_filter("duration")
    def format_duration(value):
        if value is None:
            return "—"
        if value < 1000:
            return f"{value} ms"
        return f"{value / 1000:.1f} s"

    @app.route("/")
    def index():
        if session.get("user"):
            return redirect(url_for("dashboard.overview"))
        return redirect(url_for("auth.login"))

    @app.before_request
    def start_request_timer():
        g.request_started_at = time.monotonic()

    @app.after_request
    def log_and_secure(response):
        if request.path != "/static" and not request.path.startswith("/static/"):
            if request.path not in {"/healthz", "/readyz"}:
                logger.info(
                    "request_completed",
                    extra={
                        "event": "request_completed",
                        "method": request.method,
                        "path": request.path,
                        "status_code": response.status_code,
                        "duration_ms": int(
                            (time.monotonic() - g.get("request_started_at", time.monotonic()))
                            * 1000
                        ),
                        "remote_addr": request.remote_addr,
                    },
                )

        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault(
            "Content-Security-Policy",
            "default-src 'self'; style-src 'self' 'unsafe-inline'; "
            "img-src 'self' data:; form-action 'self'; frame-ancestors 'none'",
        )
        if app.config.get("SESSION_COOKIE_SECURE"):
            response.headers.setdefault(
                "Strict-Transport-Security", "max-age=31536000; includeSubDomains"
            )
        if request.path.startswith(("/dashboard", "/login")):
            response.headers.setdefault("Cache-Control", "no-store")
        return response

    def handle_http_error(error: HTTPException):
        if _wants_json_error():
            return _json_error(error.description or error.name, error.code or 500)
        return (
            render_template(
                "error.html",
                code=error.code or 500,
                message=error.description or error.name,
            ),
            error.code or 500,
        )

    app.register_error_handler(400, handle_http_error)
    app.register_error_handler(404, handle_http_error)
    app.register_error_handler(405, handle_http_error)
    app.register_error_handler(413, handle_http_error)

    @app.errorhandler(500)
    def handle_500(error):
        db.session.rollback()
        logger.exception(
            "unhandled_error",
            extra={"event": "unhandled_error", "path": request.path},
        )
        if _wants_json_error():
            return _json_error("internal server error", 500)
        return (
            render_template(
                "error.html",
                code=500,
                message="An internal error occurred.",
            ),
            500,
        )

    return app
