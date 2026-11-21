import os
from datetime import timedelta

from werkzeug.security import generate_password_hash


def env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


class Config:
    APP_ENV = os.getenv("APP_ENV", "development")
    SECRET_KEY = os.getenv("SECRET_KEY", "dev-only-change-me")

    SQLALCHEMY_DATABASE_URI = os.getenv(
        "DATABASE_URL",
        "postgresql://admin:1234@localhost:5432/Webhook_relay",
    )
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    SQLALCHEMY_ENGINE_OPTIONS = {
        "pool_pre_ping": True,
        "pool_recycle": 280,
    }

    REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    QUEUE_NAME = os.getenv("QUEUE_NAME", "webhooks")
    REDIS_CONNECT_TIMEOUT = env_float("REDIS_CONNECT_TIMEOUT", 0.5)
    REDIS_SOCKET_TIMEOUT = env_float("REDIS_SOCKET_TIMEOUT", 1.0)

    MAX_CONTENT_LENGTH = env_int("MAX_WEBHOOK_BYTES", 5 * 1024 * 1024)
    WEBHOOK_RATE_LIMIT_PER_MINUTE = env_int("WEBHOOK_RATE_LIMIT_PER_MINUTE", 300)
    LOGIN_RATE_LIMIT = env_int("LOGIN_RATE_LIMIT", 10)
    TRUST_PROXY_HOPS = env_int("TRUST_PROXY_HOPS", 0)

    DELIVERY_CONNECT_TIMEOUT = env_int("DELIVERY_CONNECT_TIMEOUT", 5)
    DELIVERY_READ_TIMEOUT = env_int("DELIVERY_READ_TIMEOUT", 10)
    DELIVERY_LEASE_SECONDS = env_int("DELIVERY_LEASE_SECONDS", 120)
    ALLOW_PRIVATE_DESTINATIONS = env_bool("ALLOW_PRIVATE_DESTINATIONS", False)
    REQUIRE_HTTPS_DESTINATIONS = env_bool("REQUIRE_HTTPS_DESTINATIONS", True)
    ENQUEUE_DEDUPE_SECONDS = env_int("ENQUEUE_DEDUPE_SECONDS", 60)

    SCHEDULER_POLL_SECONDS = env_int("SCHEDULER_POLL_SECONDS", 30)
    RECONCILE_BATCH_SIZE = env_int("RECONCILE_BATCH_SIZE", 100)

    ADMIN_USERNAME = os.getenv("ADMIN_USERNAME", "admin")
    ADMIN_PASSWORD_HASH = os.getenv("ADMIN_PASSWORD_HASH")
    ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD")

    SESSION_COOKIE_HTTPONLY = True
    SESSION_COOKIE_SAMESITE = "Lax"
    SESSION_COOKIE_SECURE = env_bool("SESSION_COOKIE_SECURE", False)
    PERMANENT_SESSION_LIFETIME = timedelta(hours=8)

    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
    LOG_FORMAT = os.getenv("LOG_FORMAT", "json").lower()


class DevelopmentConfig(Config):
    DEBUG = True
    SESSION_COOKIE_SECURE = False


class TestingConfig(Config):
    TESTING = True
    DEBUG = False
    ALLOW_PRIVATE_DESTINATIONS = True
    REQUIRE_HTTPS_DESTINATIONS = False
    WEBHOOK_RATE_LIMIT_PER_MINUTE = 0
    SESSION_COOKIE_SECURE = False
    LOG_LEVEL = "WARNING"


class ProductionConfig(Config):
    DEBUG = False
    ALLOW_PRIVATE_DESTINATIONS = env_bool("ALLOW_PRIVATE_DESTINATIONS", False)
    REQUIRE_HTTPS_DESTINATIONS = env_bool("REQUIRE_HTTPS_DESTINATIONS", True)
    SESSION_COOKIE_SECURE = env_bool("SESSION_COOKIE_SECURE", True)
    PREFERRED_URL_SCHEME = "https"


CONFIG_MAP = {
    "development": DevelopmentConfig,
    "testing": TestingConfig,
    "production": ProductionConfig,
}


def resolve_admin_password_hash(app) -> None:
    """Use a pre-hashed password in production; allow a local dev password."""
    if not app.config.get("ADMIN_PASSWORD_HASH"):
        if app.config["APP_ENV"] == "production":
            raise RuntimeError("ADMIN_PASSWORD_HASH must be set in production")
        password = app.config.get("ADMIN_PASSWORD")
        if not password:
            password = "admin"
            app.logger.warning(
                "admin_password_default_used",
                extra={"event": "admin_password_default_used"},
            )
        app.config["ADMIN_PASSWORD_HASH"] = generate_password_hash(password)
