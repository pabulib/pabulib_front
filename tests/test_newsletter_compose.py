import unittest
import os
from pathlib import Path
from contextlib import contextmanager
from datetime import datetime
from email.message import EmailMessage
from unittest.mock import patch

from flask import Flask, url_for
from sqlalchemy import create_engine
from sqlalchemy.dialects.mysql import MEDIUMTEXT
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session

from app import routes_admin
from app.models import AdminUser, NewsletterIssue, NewsletterReminder, NewsletterSubscriber, NewsletterTemplate
from app.services.newsletter_service import personalize_newsletter_body, send_newsletter_test_email


@compiles(MEDIUMTEXT, "sqlite")
def _sqlite_mediumtext(_type, _compiler, **_kwargs):
    return "TEXT"


class NewsletterComposeTests(unittest.TestCase):
    def setUp(self):
        # No production database or SMTP connection is used by these tests.
        env_patch = patch.dict(os.environ, {
            "NEWSLETTER_TEST_EMAIL": "preview@example.org",
            "NEWSLETTER_TEST_NAME": "Preview Reader",
        })
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.engine = create_engine("sqlite://")
        for model in (AdminUser, NewsletterSubscriber, NewsletterIssue, NewsletterTemplate, NewsletterReminder):
            model.__table__.create(self.engine)
        self.addCleanup(self.engine.dispose)

        @contextmanager
        def database():
            with Session(self.engine, expire_on_commit=False) as session:
                yield session
                session.commit()

        self.database = database
        with database() as s:
            s.add(AdminUser(id=1, username="admin", password_hash="unused"))
            for number, status in ((1, "active"), (2, "active"), (3, "unsubscribed")):
                s.add(NewsletterSubscriber(
                    id=number, email=f"reader{number}@example.org", name=f"Reader {number}",
                    status=status, is_active=status == "active", unsubscribe_token=f"token-{number}",
                ))
            s.add_all([
                NewsletterTemplate(key="header", subject="Header", body_markdown="Header"),
                NewsletterTemplate(key="footer", subject="Footer", body_markdown="Footer"),
            ])

        self.app = Flask(__name__, template_folder=str(Path(routes_admin.__file__).parent / "templates"))
        self.app.config.update(SECRET_KEY="test-secret", TESTING=True, RATELIMIT_ENABLED=False)
        self.app.register_blueprint(routes_admin.bp)
        self.app.add_url_rule(
            "/newsletter/unsubscribe/<token>", endpoint="main.newsletter_unsubscribe",
            view_func=lambda token: "",
        )
        self.client = self.app.test_client()
        with self.client.session_transaction() as s:
            s["admin_user_id"] = 1
            s["admin_csrf_token"] = "csrf-test"

        def base_message(*, subject, recipient_email):
            msg = EmailMessage()
            msg["Subject"] = subject
            msg["To"] = recipient_email
            return msg

        self.transport = self._patch("app.services.newsletter_service._send_message")
        self._patch("app.services.newsletter_service._base_message", side_effect=base_message)
        self._patch("app.routes_admin.get_session", side_effect=database)
        self._patch("app.routes_admin._newsletter_mail_configured", return_value=True)
        self._patch("app.routes_admin._list_blog_posts", return_value=[])
        self.form = {
            "subject": "Edited subject", "preheader": "Edited preview", "body_markdown": "Edited **body**",
            "source_blog_slug": "chosen-edition",
        }

    def _patch(self, target, **kwargs):
        patcher = patch(target, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def post(self, *, test=False, **fields):
        return self.client.post(
            "/admin/newsletter/test" if test else "/admin/newsletter",
            data={**self.form, **fields},
            headers={"X-Requested-With": "fetch", "X-CSRF-Token": "csrf-test"},
        )

    def _tested_token(self):
        response = self.post(test=True)
        self.assertEqual(response.status_code, 200)
        return response.json["test_token"]

    def recent_send_ids(self):
        with patch("app.routes_admin.render_template", return_value="History") as render, \
             patch("app.routes_admin._newsletter_stats_placeholders", return_value={}):
            response = self.client.get("/admin/newsletter?tab=sends")
        self.assertEqual(response.status_code, 200)
        return [issue.id for issue in render.call_args.kwargs["issues"]]

    def send(self, token, **overrides):
        fields = {"action": "send", "test_token": token, "test_approved": "1",
                  "recipient_ids": ["2"], "recipient_count": "1"}
        fields.update(overrides)
        return self.post(**fields)

    def test_test_email_ignores_recipient_fields_and_preserves_edited_draft(self):
        response = self.post(test=True, recipient_ids=["1", "2", "3"], recipient_email="wrong@example.org")
        self.assertEqual(response.status_code, 200)
        self.assertIn("test_token", response.json)
        self.transport.assert_called_once()
        msg = self.transport.call_args.args[0]
        self.assertEqual(msg["To"], "preview@example.org")
        self.assertEqual(msg["Subject"], "[TEST] Edited subject")
        html = msg.get_body(preferencelist=("html",)).get_content()
        self.assertIn("Hi Preview Reader,", html)
        self.assertIn("Edited <strong>body</strong>", html)
        self.assertNotIn("/unsubscribe/", html)
        with self.database() as s:
            issue = s.query(NewsletterIssue).one()
            self.assertEqual(issue.body_markdown, self.form["body_markdown"])
            self.assertEqual(issue.source_blog_slug, "chosen-edition")
            self.assertEqual(issue.status, "test")
            self.assertEqual(issue.recipient_count, 0)
            self.assertEqual(issue.sent_count, 0)
        self.assertEqual(self.recent_send_ids(), [])

    def test_recent_sends_excludes_tests_and_drafts_before_applying_limit(self):
        with self.database() as s:
            deliveries = []
            for status in ("sent", "partial", "sending"):
                issue = NewsletterIssue(
                    subject=f"Delivery {status}", body_markdown="Body", body_html="<p>Body</p>",
                    status=status, recipient_count=1, sent_count=1 if status == "sent" else 0,
                    failed_count=1 if status == "partial" else 0, created_at=datetime(2026, 1, 1),
                )
                s.add(issue)
                s.flush()
                deliveries.append(issue.id)
            for number in range(25):
                s.add(NewsletterIssue(
                    subject="Excluded", body_markdown="Body", body_html="<p>Body</p>",
                    status="draft" if number % 2 else "test", created_at=datetime(2026, 2, 1),
                ))
        self.assertCountEqual(self.recent_send_ids(), deliveries)
        self.transport.assert_not_called()

    def test_repeated_tests_count_only_after_approved_delivery(self):
        self._tested_token()
        token = self._tested_token()
        self.post(action="draft")
        self.assertEqual(self.recent_send_ids(), [])
        self.assertEqual(self.send(token).status_code, 200)
        ids = self.recent_send_ids()
        self.assertEqual(len(ids), 1)
        with self.database() as s:
            delivery = s.get(NewsletterIssue, ids[0])
            self.assertEqual((delivery.status, delivery.sent_count, delivery.recipient_count), ("sent", 1, 1))
            self.assertEqual(s.query(NewsletterIssue).filter_by(status="test").count(), 1)
            self.assertEqual(s.query(NewsletterIssue).filter_by(status="draft").count(), 1)

    def test_existing_approved_draft_can_still_send_after_deployment(self):
        token = self._tested_token()
        with self.database() as s:
            s.query(NewsletterIssue).one().status = "draft"
        self.assertEqual(self.recent_send_ids(), [])
        self.assertEqual(self.send(token).status_code, 200)
        self.assertEqual(len(self.recent_send_ids()), 1)

    def test_compose_renders_registered_test_endpoint_and_configured_recipient(self):
        # Render the real template and build the actual newsletter URLs.
        # Unrelated navigation links do not need their blueprints in this test app.
        def navigation_url(endpoint, **kwargs):
            if endpoint in {"admin.admin_newsletter_test", "admin.admin_newsletter"}:
                return url_for(endpoint, **kwargs)
            return "#"

        self.app.jinja_env.globals["url_for"] = navigation_url
        with patch("app.routes_admin._newsletter_stats_placeholders", return_value={}):
            response = self.client.get("/admin/newsletter?tab=compose")
            self.assertEqual(response.status_code, 200)
            page = response.get_data(as_text=True)
            self.assertIn('data-test-url="/admin/newsletter/test"', page)
            self.assertIn('data-test-configured="1"', page)
            self.assertIn('Send test to Preview Reader', page)
            self.assertIn('Send a test to preview@example.org', page)
            with patch.dict(os.environ, {"NEWSLETTER_TEST_EMAIL": ""}):
                response = self.client.get("/admin/newsletter?tab=compose")
                self.assertEqual(response.status_code, 200)
                page = response.get_data(as_text=True)
                self.assertIn('data-test-configured="0"', page)
                self.assertIn('id="testNewsletterBtn" disabled', page)

    def test_unconfigured_test_recipient_never_sends_or_creates_approval(self):
        with patch.dict(os.environ, {"NEWSLETTER_TEST_EMAIL": "  "}):
            response = self.post(test=True)
            self.assertEqual(response.status_code, 503)
            self.assertNotIn("test_token", response.json)
            with self.assertRaisesRegex(RuntimeError, "not configured"):
                send_newsletter_test_email(subject="Subject", body_html="Body", body_text="Body")
        self.transport.assert_not_called()
        with self.database() as s:
            self.assertEqual(s.query(NewsletterIssue).count(), 0)

    def test_test_name_is_optional_and_address_is_read_from_environment(self):
        with patch.dict(os.environ, {"NEWSLETTER_TEST_EMAIL": " second-preview@example.org ", "NEWSLETTER_TEST_NAME": ""}):
            response = self.post(test=True)
        self.assertEqual(response.status_code, 200)
        self.assertIn("second-preview@example.org", response.json["message"])
        message = self.transport.call_args.args[0]
        self.assertEqual(message["To"], "second-preview@example.org")
        self.assertTrue(message.get_body(preferencelist=("plain",)).get_content().startswith("Hi,\n"))

    def test_send_requires_successful_test_and_explicit_approval_of_same_content(self):
        self.assertEqual(self.send("").status_code, 409)
        self.transport.assert_not_called()
        token = self._tested_token()
        self.transport.reset_mock()
        for overrides in ({"test_approved": "0"}, {"subject": "Changed"}, {"body_markdown": "Changed"}, {"preheader": "Changed"}, {"greeting_template": "Hello {name}!"}, {"greeting_template": ""}, {"test_token": token + "tampered"}):
            with self.subTest(overrides=overrides):
                self.assertEqual(self.send(token, **overrides).status_code, 409)
        self.transport.assert_not_called()

    def test_changed_shared_template_invalidates_test(self):
        token = self._tested_token()
        self.transport.reset_mock()
        with self.database() as s:
            s.query(NewsletterTemplate).filter_by(key="footer").one().body_markdown = "New footer"
        self.assertEqual(self.send(token).status_code, 409)
        self.transport.assert_not_called()

    def test_expired_or_other_admin_approval_cannot_send(self):
        token = self._tested_token()
        self.transport.reset_mock()
        with self.app.app_context():
            serializer = routes_admin._newsletter_test_serializer()
            proof = serializer.loads(token)
            with patch("itsdangerous.timed.time.time", return_value=0):
                expired = serializer.dumps(proof)
        self.assertEqual(self.send(expired).status_code, 409)
        with self.client.session_transaction() as s:
            s["admin_user_id"] = 2
        self.assertEqual(self.send(token).status_code, 409)
        self.transport.assert_not_called()

    def test_only_selected_active_recipients_are_sent_once_and_editor_gets_json(self):
        token = self._tested_token()
        self.transport.reset_mock()
        response = self.send(token)
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json["ok"])
        self.assertTrue(response.json["delivery_finished"])
        self.assertNotIn("Location", response.headers)
        self.transport.assert_called_once()
        self.assertEqual(self.transport.call_args.args[0]["To"], "reader2@example.org")
        self.assertEqual(self.send(token).status_code, 409)
        self.transport.assert_called_once()
        with self.database() as s:
            issue = s.query(NewsletterIssue).one()
            self.assertEqual((issue.status, issue.recipient_count, issue.sent_count), ("sent", 1, 1))

    def test_empty_changed_or_inactive_recipient_selection_cannot_send(self):
        token = self._tested_token()
        self.transport.reset_mock()
        for ids, count, status in (([], "0", 400), (["1", "3"], "2", 409), (["1", "2"], "1", 409)):
            self.assertEqual(self.send(token, recipient_ids=ids, recipient_count=count).status_code, status)
        self.transport.assert_not_called()

    def test_save_draft_returns_json_with_no_send_or_redirect(self):
        response = self.post(action="draft", greeting_template="Hello {name}!")
        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.json["ok"])
        self.assertFalse(response.json["delivery_finished"])
        self.assertNotIn("Location", response.headers)
        self.transport.assert_not_called()
        with self.database() as s:
            self.assertEqual(s.query(NewsletterIssue).one().greeting_template, "Hello {name}!")

    def test_custom_greeting_is_saved_and_personalized_in_test_and_delivery(self):
        self.form["greeting_template"] = "Welcome {name}!"
        token = self._tested_token()
        test_message = self.transport.call_args.args[0]
        self.assertIn("Welcome Preview Reader!", test_message.get_body(preferencelist=("plain",)).get_content())
        self.assertIn("Welcome Preview Reader!", test_message.get_body(preferencelist=("html",)).get_content())
        self.assertEqual(self.send(token).status_code, 200)
        message = self.transport.call_args.args[0]
        self.assertIn("Welcome Reader 2!", message.get_body(preferencelist=("plain",)).get_content())
        self.assertIn("Welcome Reader 2!", message.get_body(preferencelist=("html",)).get_content())
        self.assertNotIn("Hi Reader", message.get_body(preferencelist=("html",)).get_content())
        with self.database() as s:
            self.assertEqual(s.query(NewsletterIssue).one().greeting_template, "Welcome {name}!")

    def test_blank_greeting_skips_it_in_test_and_delivery(self):
        self.form["greeting_template"] = ""
        token = self._tested_token()
        self.assertEqual(self.send(token).status_code, 200)
        for call in self.transport.call_args_list:
            message = call.args[0]
            self.assertTrue(message.get_body(preferencelist=("plain",)).get_content().startswith("Edited body"))
            self.assertNotIn("Hi ", message.get_body(preferencelist=("html",)).get_content())
        with self.database() as s:
            self.assertEqual(s.query(NewsletterIssue).one().greeting_template, "")

    def test_oversized_greeting_is_rejected_before_any_email_is_sent(self):
        self.assertEqual(self.post(test=True, greeting_template="x" * 256).status_code, 400)
        self.assertEqual(self.post(action="draft", greeting_template="x" * 256).status_code, 400)
        self.transport.assert_not_called()

    def test_greeting_handles_missing_names_and_html_as_literal_text(self):
        for template, name, expected in (
            ("Hi {name},", "", "Hi,"),
            ("Hello {name}!", "  ", "Hello!"),
            ("Hello {name}!", "  Reader   One ", "Hello Reader One!"),
            ("Hello everyone!", "Reader", "Hello everyone!"),
        ):
            with self.subTest(template=template, name=name):
                html, plain = personalize_newsletter_body("<p>Body</p>", "Body", name, greeting_template=template)
                self.assertEqual(html, f"<p>{expected}</p>\n<p>Body</p>")
                self.assertEqual(plain, f"{expected}\n\nBody")
        html, plain = personalize_newsletter_body(
            "<p>Body</p>", "Body", "<b>Reader</b>", greeting_template="Hello {name} & <friends>!"
        )
        self.assertIn("Hello &lt;b&gt;Reader&lt;/b&gt; &amp; &lt;friends&gt;!", html)
        self.assertIn("Hello <b>Reader</b> & <friends>!", plain)

    def test_failed_test_does_not_issue_approval(self):
        self.transport.side_effect = RuntimeError("SMTP unavailable")
        with self.assertLogs(self.app.logger, level="ERROR"):
            response = self.post(test=True)
        self.assertEqual(response.status_code, 502)
        self.assertNotIn("test_token", response.json)
        with self.database() as s:
            self.assertEqual(s.query(NewsletterIssue).count(), 0)

    def test_interrupted_delivery_cannot_reuse_approval(self):
        token = self._tested_token()
        self.transport.reset_mock()
        self.transport.side_effect = SystemExit("worker interrupted")
        with self.assertRaises(SystemExit):
            self.send(token)
        self.transport.side_effect = None
        self.assertEqual(self.send(token).status_code, 409)
        self.transport.assert_called_once()
        with self.database() as s:
            self.assertEqual(s.query(NewsletterIssue).one().status, "sending")

    def test_partial_delivery_is_recorded_and_cannot_be_retried(self):
        token = self._tested_token()
        self.transport.reset_mock()
        self.transport.side_effect = [None, RuntimeError("SMTP failure")]
        response = self.send(token, recipient_ids=["1", "2"], recipient_count="2")
        self.assertFalse(response.json["ok"])
        self.assertTrue(response.json["delivery_finished"])
        with self.database() as s:
            issue = s.query(NewsletterIssue).one()
            self.assertEqual((issue.status, issue.sent_count, issue.failed_count), ("partial", 1, 1))
        self.assertEqual(self.send(token).status_code, 409)
        self.assertEqual(self.transport.call_count, 2)

    def test_test_route_requires_login_and_csrf(self):
        response = self.app.test_client().post("/admin/newsletter/test", data=self.form)
        self.assertEqual(response.status_code, 302)
        response = self.client.post("/admin/newsletter/test", data=self.form)
        self.assertEqual(response.status_code, 400)
        self.transport.assert_not_called()


if __name__ == "__main__":
    unittest.main()
