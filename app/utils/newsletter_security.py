import os
import time
from typing import Any, Mapping, Tuple

import requests
from flask import current_app
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer


FORM_TOKEN_SALT = "newsletter-signup-form-v1"
FORM_TOKEN_MAX_AGE_SECONDS = 2 * 60 * 60
FORM_MIN_FILL_SECONDS = 3
TURNSTILE_ACTION = "newsletter_signup"
TURNSTILE_SITEVERIFY_URL = (
    "https://challenges.cloudflare.com/turnstile/v0/siteverify"
)
TURNSTILE_TIMEOUT_SECONDS = 5


def _serializer() -> URLSafeTimedSerializer:
    return URLSafeTimedSerializer(
        current_app.config["SECRET_KEY"], salt=FORM_TOKEN_SALT
    )


def create_newsletter_form_token() -> str:
    """Create a signed token proving that the signup form was rendered."""
    return _serializer().dumps({"purpose": "newsletter-signup", "shown_at": time.time()})


def validate_newsletter_form(
    payload: Mapping[str, Any],
) -> Tuple[bool, str]:
    """Reject direct/instant submissions and common honeypot-filling bots."""
    if str(payload.get("website") or "").strip():
        return False, "bot"

    token = str(payload.get("form_token") or "").strip()
    if not token:
        return False, "missing"

    try:
        data = _serializer().loads(token, max_age=FORM_TOKEN_MAX_AGE_SECONDS)
    except SignatureExpired:
        return False, "expired"
    except BadSignature:
        return False, "invalid"

    if not isinstance(data, dict) or data.get("purpose") != "newsletter-signup":
        return False, "invalid"
    try:
        shown_at = float(data["shown_at"])
    except (KeyError, TypeError, ValueError):
        return False, "invalid"

    age = time.time() - shown_at
    if age < FORM_MIN_FILL_SECONDS:
        return False, "too_fast"
    return True, "ok"


def turnstile_site_key() -> str:
    return str(
        current_app.config.get("TURNSTILE_SITE_KEY")
        or os.environ.get("TURNSTILE_SITE_KEY", "")
    ).strip()


def _turnstile_secret_key() -> str:
    return str(
        current_app.config.get("TURNSTILE_SECRET_KEY")
        or os.environ.get("TURNSTILE_SECRET_KEY", "")
    ).strip()


def turnstile_is_enabled() -> bool:
    """Only render and enforce Turnstile when both halves are configured."""
    return bool(turnstile_site_key() and _turnstile_secret_key())


def validate_turnstile(payload: Mapping[str, Any]) -> Tuple[bool, str]:
    """Validate the single-use browser challenge with Cloudflare Siteverify."""
    site_key = turnstile_site_key()
    secret_key = _turnstile_secret_key()
    if not site_key and not secret_key:
        return True, "disabled"
    if not site_key or not secret_key:
        current_app.logger.error("newsletter_turnstile_incomplete_configuration")
        return False, "configuration"

    token = str(payload.get("cf-turnstile-response") or "").strip()
    if not token or len(token) > 2048:
        return False, "missing"

    try:
        response = requests.post(
            TURNSTILE_SITEVERIFY_URL,
            data={"secret": secret_key, "response": token},
            timeout=TURNSTILE_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        result = response.json()
    except (requests.RequestException, ValueError):
        current_app.logger.exception("newsletter_turnstile_siteverify_failed")
        return False, "unavailable"

    if not result.get("success"):
        return False, "rejected"
    if result.get("action") != TURNSTILE_ACTION:
        return False, "action"

    expected_hostnames = {
        hostname.strip().lower()
        for hostname in str(
            current_app.config.get("TURNSTILE_EXPECTED_HOSTNAMES")
            or os.environ.get("TURNSTILE_EXPECTED_HOSTNAMES", "")
        ).split(",")
        if hostname.strip()
    }
    response_hostname = str(result.get("hostname") or "").lower()
    if expected_hostnames and response_hostname not in expected_hostnames:
        return False, "hostname"
    return True, "ok"
