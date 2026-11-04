import time
from unittest.mock import Mock, patch

import requests
from flask import Flask
from itsdangerous import URLSafeTimedSerializer

from app.utils.newsletter_security import (
    FORM_TOKEN_SALT,
    create_newsletter_form_token,
    validate_newsletter_form,
    validate_turnstile,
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


def test_turnstile_is_optional_when_unconfigured():
    app = _app()
    with app.app_context():
        assert validate_turnstile({}) == (True, "disabled")


def test_turnstile_rejects_missing_and_invalid_tokens():
    app = _app()
    app.config.update(TURNSTILE_SITE_KEY="site", TURNSTILE_SECRET_KEY="secret")
    with app.app_context():
        assert validate_turnstile({}) == (False, "missing")
        result = Mock()
        result.raise_for_status.return_value = None
        result.json.return_value = {"success": False, "error-codes": ["invalid-input-response"]}
        with patch("app.utils.newsletter_security.requests.post", return_value=result):
            assert validate_turnstile({"cf-turnstile-response": "bad"}) == (
                False,
                "rejected",
            )


def test_turnstile_validates_action_and_hostname():
    app = _app()
    app.config.update(
        TURNSTILE_SITE_KEY="site",
        TURNSTILE_SECRET_KEY="secret",
        TURNSTILE_EXPECTED_HOSTNAMES="pabulib.org,www.pabulib.org",
    )
    result = Mock()
    result.raise_for_status.return_value = None
    result.json.return_value = {
        "success": True,
        "action": "newsletter_signup",
        "hostname": "pabulib.org",
    }
    with app.app_context(), patch(
        "app.utils.newsletter_security.requests.post", return_value=result
    ) as siteverify:
        assert validate_turnstile({"cf-turnstile-response": "valid-token"}) == (
            True,
            "ok",
        )
        assert siteverify.call_args.kwargs["data"] == {
            "secret": "secret",
            "response": "valid-token",
        }


def test_signup_blocks_unverified_requests_before_database_or_email_access():
    from app.routes import bp

    app = _app()
    app.config.update(
        TESTING=True,
        RATELIMIT_ENABLED=False,
        TURNSTILE_SITE_KEY="site",
        TURNSTILE_SECRET_KEY="secret",
        TURNSTILE_EXPECTED_HOSTNAMES="pabulib.org",
    )
    app.register_blueprint(bp)
    serializer = URLSafeTimedSerializer("test-secret", salt=FORM_TOKEN_SALT)
    payload = {
        "form_token": serializer.dumps(
            {"purpose": "newsletter-signup", "shown_at": time.time() - 5}
        ),
        "name": "Test",
        "email": "test@example.org",
    }
    cases = [
        (None, None, 400),
        ("invalid", {"success": False}, 400),
        ("used", {"success": False, "error-codes": ["timeout-or-duplicate"]}, 400),
        ("wrong-action", {"success": True, "action": "another_form", "hostname": "pabulib.org"}, 400),
        ("wrong-host", {"success": True, "action": "newsletter_signup", "hostname": "example.org"}, 400),
        ("unavailable", requests.Timeout(), 503),
    ]
    for token, result, status in cases:
        data = dict(payload)
        if token:
            data["cf-turnstile-response"] = token
        with (
            patch("app.utils.newsletter_security.requests.post") as siteverify,
            patch("app.routes.get_session") as database,
            patch("app.routes._send_confirmation_email") as email,
            patch("app.routes._send_new_subscriber_notification") as notification,
        ):
            if isinstance(result, Exception):
                siteverify.side_effect = result
            else:
                siteverify.return_value.json.return_value = result
            response = app.test_client().post(
                "/newsletter/signup", json=data, base_url="https://pabulib.org"
            )
            assert response.status_code == status, (token, response.get_json())
            assert response.get_json()["ok"] is False
            database.assert_not_called()
            email.assert_not_called()
            notification.assert_not_called()
            if token is None:
                siteverify.assert_not_called()
