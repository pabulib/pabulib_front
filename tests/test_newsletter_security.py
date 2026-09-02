import time

from flask import Flask
from itsdangerous import URLSafeTimedSerializer

from app.utils.newsletter_security import (
    FORM_TOKEN_SALT,
    create_newsletter_form_token,
    validate_newsletter_form,
)


def _app():
    app = Flask(__name__)
    app.config["SECRET_KEY"] = "test-secret"
    return app


def test_newsletter_form_accepts_a_human_speed_submission():
    app = _app()
    with app.app_context():
        serializer = URLSafeTimedSerializer("test-secret", salt=FORM_TOKEN_SALT)
        token = serializer.dumps(
            {"purpose": "newsletter-signup", "shown_at": time.time() - 5}
        )
        assert validate_newsletter_form(
            {"form_token": token, "website": ""}
        ) == (True, "ok")


def test_newsletter_form_rejects_honeypot_and_missing_token():
    app = _app()
    with app.app_context():
        assert validate_newsletter_form({"website": "https://spam.example"}) == (
            False,
            "bot",
        )
        assert validate_newsletter_form({}) == (False, "missing")


def test_newsletter_form_rejects_tampering_and_instant_submission():
    app = _app()
    with app.app_context():
        token = create_newsletter_form_token()
        assert validate_newsletter_form({"form_token": token}) == (
            False,
            "too_fast",
        )
        assert validate_newsletter_form({"form_token": token + "x"}) == (
            False,
            "invalid",
        )
