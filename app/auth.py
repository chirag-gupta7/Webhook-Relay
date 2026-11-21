import hmac
import logging
import secrets
from functools import wraps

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
from werkzeug.security import check_password_hash

from app.ratelimit import check_rate_limit

auth_bp = Blueprint("auth", __name__)
logger = logging.getLogger("webhook_relay.auth")


def get_csrf_token() -> str:
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


def validate_csrf() -> bool:
    supplied = request.form.get("csrf_token") or request.headers.get("X-CSRF-Token")
    expected = session.get("_csrf_token")
    return bool(
        supplied
        and expected
        and hmac.compare_digest(str(supplied), str(expected))
    )


def protect_csrf() -> None:
    if request.method in {"POST", "PUT", "PATCH", "DELETE"} and not validate_csrf():
        abort(400, description="Invalid or missing CSRF token")


def login_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if not session.get("user"):
            return redirect(url_for("auth.login"))
        return view(*args, **kwargs)

    return wrapped


@auth_bp.before_request
def _csrf_for_auth() -> None:
    protect_csrf()


@auth_bp.route("/login", methods=["GET", "POST"])
def login():
    if session.get("user"):
        return redirect(url_for("dashboard.overview"))

    if request.method == "POST":
        if not check_rate_limit(
            current_app.extensions.get("redis"),
            f"login:{request.remote_addr}",
            current_app.config["LOGIN_RATE_LIMIT"],
            300,
        ):
            logger.warning(
                "login_rate_limited",
                extra={"event": "login_rate_limited", "remote_addr": request.remote_addr},
            )
            flash("Too many login attempts. Try again in a few minutes.", "error")
            return render_template("login.html"), 429, {"Retry-After": "300"}

        username = request.form.get("username", "")
        password = request.form.get("password", "")
        valid_user = hmac.compare_digest(
            username, current_app.config["ADMIN_USERNAME"]
        )
        # Always run the password hash check to avoid username timing leakage.
        valid_password = check_password_hash(
            current_app.config["ADMIN_PASSWORD_HASH"], password
        )

        if valid_user and valid_password:
            session.clear()
            session.permanent = True
            session["user"] = username
            session["_csrf_token"] = secrets.token_urlsafe(32)
            logger.info(
                "login_succeeded",
                extra={"event": "login_succeeded", "remote_addr": request.remote_addr},
            )
            return redirect(url_for("dashboard.overview"))

        logger.warning(
            "login_failed",
            extra={"event": "login_failed", "remote_addr": request.remote_addr},
        )
        flash("Invalid username or password.", "error")

    return render_template("login.html")


@auth_bp.post("/logout")
def logout():
    user = session.get("user")
    session.clear()
    logger.info("logout", extra={"event": "logout", "source": user or ""})
    flash("You have been signed out.", "success")
    return redirect(url_for("auth.login"))
