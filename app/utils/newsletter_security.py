import time
from typing import Any, Mapping, Tuple

from flask import current_app
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer


FORM_TOKEN_SALT = "newsletter-signup-form-v1"
FORM_TOKEN_MAX_AGE_SECONDS = 2 * 60 * 60
FORM_MIN_FILL_SECONDS = 3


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
