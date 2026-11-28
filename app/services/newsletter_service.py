from __future__ import annotations

import os
import re
import smtplib
import ssl
from html import escape
from dataclasses import dataclass
from email.message import EmailMessage
from email.utils import formataddr, getaddresses
from typing import Optional

from flask import request, url_for


DEFAULT_NEWSLETTER_GREETING = "Hi {name},"


def get_newsletter_test_recipient() -> tuple[str, str]:
    return (
        os.environ.get("NEWSLETTER_TEST_EMAIL", "").strip(),
        os.environ.get("NEWSLETTER_TEST_NAME", "").strip(),
    )


@dataclass(frozen=True)
class MailConfig:
    host: str
    port: int
    username: str
    password: str
    from_email: str
    from_name: str
    use_tls: bool
    use_ssl: bool


def get_mail_config() -> Optional[MailConfig]:
    host = (os.environ.get("SMTP_HOST") or "").strip()
    username = (os.environ.get("SMTP_USERNAME") or "").strip()
    password = os.environ.get("SMTP_PASSWORD") or ""
    from_email = (
        os.environ.get("NEWSLETTER_FROM_EMAIL") or "pabulib@uj.edu.pl"
    ).strip()
    if not host or not from_email:
        return None

    try:
        port = int(os.environ.get("SMTP_PORT") or "587")
    except ValueError:
        port = 587

    return MailConfig(
        host=host,
        port=port,
        username=username,
        password=password,
        from_email=from_email,
        from_name=(os.environ.get("NEWSLETTER_FROM_NAME") or "Pabulib").strip(),
        use_tls=(
            os.environ.get("SMTP_USE_TLS", "1").strip().lower()
            in {"1", "true", "yes"}
        ),
        use_ssl=(
            os.environ.get("SMTP_USE_SSL", "0").strip().lower()
            in {"1", "true", "yes"}
        ),
    )


def is_mail_configured() -> bool:
    return get_mail_config() is not None


def _send_message(msg: EmailMessage) -> None:
    config = get_mail_config()
    if config is None:
        raise RuntimeError("SMTP is not configured.")

    if config.use_ssl:
        with smtplib.SMTP_SSL(
            config.host, config.port, context=ssl.create_default_context()
        ) as smtp:
            _login_if_needed(smtp, config)
            smtp.send_message(msg)
        return

    with smtplib.SMTP(config.host, config.port) as smtp:
        if config.use_tls:
            smtp.starttls(context=ssl.create_default_context())
        _login_if_needed(smtp, config)
        smtp.send_message(msg)


def _base_message(*, subject: str, recipient_email: str) -> EmailMessage:
    config = get_mail_config()
    if config is None:
        raise RuntimeError("SMTP is not configured.")

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = formataddr((config.from_name, config.from_email))
    msg["To"] = recipient_email
    return msg


def _public_base_url() -> str:
    configured = (os.environ.get("PUBLIC_BASE_URL") or "").strip().rstrip("/")
    if configured:
        return configured
    try:
        if request:
            return request.url_root.rstrip("/")
    except RuntimeError:
        pass
    return "https://pabulib.org"


def _absolutize_relative_urls(html_text: str, base_url: str) -> str:
    if not html_text or not base_url:
        return html_text

    def _replace(match: re.Match) -> str:
        attr, quote, path = match.group(1), match.group(2), match.group(3)
        return f"{attr}={quote}{base_url}{path}{quote}"

    # Only rewrite root-relative paths (starting with a single "/"), since
    # email clients have no base URL to resolve them against.
    return re.sub(
        r'(src|href)=(["\'])(/(?!/)[^"\']*)\2',
        _replace,
        html_text,
    )


def _style_email_markdown_html(html_text: str) -> str:
    styled = _absolutize_relative_urls(html_text or "", _public_base_url())
    table_styles = {
        "table": "width:100%;border-collapse:collapse;margin:20px 0;font-size:14px;",
        "th": "border:1px solid #cbd5e1;background:#f1f5f9;padding:10px;text-align:left;font-weight:800;color:#0f172a;",
        "td": "border:1px solid #e2e8f0;padding:10px;text-align:left;color:#334155;",
    }

    def _style_table_tag(match: re.Match) -> str:
        tag, attributes = match.groups()
        default_style = table_styles[tag.lower()]
        has_style = False

        def _merge_style(attribute: re.Match) -> str:
            nonlocal has_style
            name, value = attribute.groups()
            if name.lower() != "style":
                return attribute.group(0)
            has_style = True
            # Markdown adds inline alignment to numeric columns. Keep it after
            # the defaults so it wins, within a single style attribute.
            quote = value[0] if value[0] in "\"'" else '"'
            existing_style = value[1:-1] if value[0] in "\"'" else value
            return f" {name}={quote}{default_style}{existing_style}{quote}"

        attributes = re.sub(
            r'''\s+([^\s=]+)\s*=\s*("[^"]*"|'[^']*'|[^\s"'=<>`]+)''',
            _merge_style,
            attributes,
        )
        if not has_style:
            attributes += f' style="{default_style}"'
        return f"<{tag}{attributes}>"

    styled = re.sub(
        r'''<(table|th|td)\b((?:[^<>"']|"[^"]*"|'[^']*')*)>''',
        _style_table_tag,
        styled,
        flags=re.IGNORECASE,
    )
    replacements = [
        (r"<h1>", '<h1 style="margin:0 0 18px 0;font-size:30px;line-height:1.18;color:#0f172a;font-weight:800;">'),
        (r"<h2>", '<h2 style="margin:30px 0 12px 0;font-size:23px;line-height:1.25;color:#0f172a;font-weight:800;">'),
        (r"<h3>", '<h3 style="margin:24px 0 10px 0;font-size:19px;line-height:1.3;color:#1e293b;font-weight:800;">'),
        (r"<p>", '<p style="margin:0 0 16px 0;">'),
        (r"<ul>", '<ul style="list-style-type:disc;list-style-position:outside;margin:0 0 18px 0;padding:0 0 0 24px;">'),
        (r"<ol>", '<ol style="list-style-type:decimal;list-style-position:outside;margin:0 0 18px 0;padding:0 0 0 24px;">'),
        (r"<li>", '<li style="display:list-item;margin:0 0 8px 0;padding-left:4px;">'),
        (r"<em>", '<em style="color:#64748b;font-style:italic;">'),
        (r"<blockquote>", '<blockquote style="margin:22px 0;padding:14px 18px;border-left:4px solid #4f46e5;background:#eef2ff;color:#334155;border-radius:0 8px 8px 0;">'),
        (r"<pre>", '<pre style="margin:18px 0;padding:16px;overflow:auto;border-radius:8px;background:#0f172a;color:#e2e8f0;font-size:13px;line-height:1.55;">'),
        (r"<code>", '<code style="font-family:Menlo,Consolas,monospace;background:#eff6ff;color:#1e3a8a;border-radius:5px;padding:2px 5px;font-size:0.92em;">'),
        (r"<hr>", '<hr style="border:0;border-top:1px solid #e2e8f0;margin:28px 0;">'),
    ]
    for pattern, replacement in replacements:
        styled = re.sub(pattern, replacement, styled)
    styled = re.sub(
        r"<a\s+href=\"([^\"]+)\"([^>]*)>",
        r'<a href="\1" style="color:#4338ca;font-weight:700;text-decoration:none;">',
        styled,
    )
    styled = re.sub(
        r'<a href="([^"]+)" style="color:#4338ca;font-weight:700;text-decoration:none;">Confirm newsletter signup</a>',
        (
            r'<a href="\1" style="display:inline-block;margin:4px 0 18px 0;'
            r'background:#4338ca;color:#ffffff;font-weight:800;text-decoration:none;'
            r'border-radius:8px;padding:13px 18px;">Confirm newsletter signup</a>'
        ),
        styled,
    )
    styled = re.sub(
        r"<img\s+([^>]*?)>",
        r'<img \1 style="display:block;max-width:100%;height:auto;border-radius:8px;border:1px solid #e2e8f0;margin:20px 0;">',
        styled,
    )
    styled = styled.replace(
        '<pre style="margin:18px 0;padding:16px;overflow:auto;border-radius:8px;background:#0f172a;color:#e2e8f0;font-size:13px;line-height:1.55;"><code style="font-family:Menlo,Consolas,monospace;background:#eff6ff;color:#1e3a8a;border-radius:5px;padding:2px 5px;font-size:0.92em;">',
        '<pre style="margin:18px 0;padding:16px;overflow:auto;border-radius:8px;background:#0f172a;color:#e2e8f0;font-size:13px;line-height:1.55;"><code style="font-family:Menlo,Consolas,monospace;background:transparent;color:inherit;border-radius:0;padding:0;font-size:1em;">',
    )
    return styled


def render_newsletter_html(
    body_html: str,
    unsubscribe_url: str = "",
    preheader: str = "",
    header_html: str = "",
    footer_html: str = "",
) -> str:
    safe_preheader = preheader or "Latest news from Pabulib"
    safe_header = _style_email_markdown_html(header_html).strip()
    safe_body = _style_email_markdown_html(body_html)
    safe_footer = _style_email_markdown_html(footer_html or (
        "<p>You received this email because you signed up for the Pabulib newsletter.</p>"
        "<p>If you have any questions, you can reply to this email anytime.</p>"
        "<p>&copy; Pabulib 2026</p>"
    ))
    header_block = (
        '<tr><td style="padding:0 0 18px 0;border-bottom:1px solid #e2e8f0;font-size:14px;line-height:1.55;color:#475569;">'
        f"{safe_header}"
        "</td></tr>"
        '<tr><td style="height:24px;line-height:24px;font-size:0;">&nbsp;</td></tr>'
        if safe_header
        else ""
    )
    return f"""\
<!doctype html>
<html>
  <body style="margin:0;padding:0;background:#f5f7fb;color:#0f172a;font-family:Arial,sans-serif;">
    <div style="display:none;max-height:0;overflow:hidden;opacity:0;color:transparent;">{safe_preheader}</div>
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="width:100%;background:#f5f7fb;border-collapse:collapse;">
      <tr>
        <td align="center" style="padding:30px 12px;">
          <table role="presentation" width="680" cellpadding="0" cellspacing="0" style="width:680px;max-width:680px;border-collapse:separate;border-spacing:0;">
            <tr>
              <td style="background:#0f172a;border-radius:10px 10px 0 0;padding:28px 34px;text-align:left;">
                <div style="font-size:30px;font-weight:800;line-height:1;color:#ffffff;letter-spacing:0;">Pabulib</div>
                <div style="margin-top:9px;font-size:13px;line-height:1.4;color:#c7d2fe;font-weight:700;">Participatory budgeting library</div>
              </td>
            </tr>
            <tr>
              <td style="background:#ffffff;border:1px solid #e2e8f0;border-top:0;border-radius:0 0 10px 10px;padding:34px;">
                <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="width:100%;border-collapse:collapse;">
                  {header_block}
                  <tr>
                    <td style="font-size:16px;line-height:1.72;color:#0f172a;">{safe_body}</td>
                  </tr>
                </table>
              </td>
            </tr>
            <tr><td style="height:18px;line-height:18px;font-size:0;">&nbsp;</td></tr>
            <tr>
              <td style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:22px 24px;text-align:center;font-size:12px;line-height:1.55;color:#64748b;">
                {safe_footer}
                {f'<p style="margin:10px 0 0 0;"><a href="{unsubscribe_url}" style="color:#4338ca;">Unsubscribe</a></p>' if unsubscribe_url else ''}
              </td>
            </tr>
          </table>
        </td>
      </tr>
    </table>
  </body>
</html>
"""


def personalize_newsletter_body(
    body_html: str, body_text: str, recipient_name: str = "", *,
    greeting_template: str = DEFAULT_NEWSLETTER_GREETING,
) -> tuple[str, str]:
    name = " ".join((recipient_name or "").split())
    greeting_text = " ".join(greeting_template.replace("{name}", name).split())
    greeting_text = re.sub(r"\s+([,.;:!?])", r"\1", greeting_text)
    if not greeting_text:
        return body_html, body_text
    greeting_html = f"<p>{escape(greeting_text)}</p>"
    return f"{greeting_html}\n{body_html}", f"{greeting_text}\n\n{body_text}"


def send_newsletter_email(
    *,
    recipient_email: str,
    subject: str,
    body_html: str,
    body_text: str,
    unsubscribe_token: str,
    recipient_name: str = "",
    greeting_template: str = DEFAULT_NEWSLETTER_GREETING,
    preheader: str = "",
    header_html: str = "",
    footer_html: str = "",
    footer_text: str = "",
) -> None:
    unsubscribe_url = url_for(
        "main.newsletter_unsubscribe",
        token=unsubscribe_token,
        _external=True,
    )
    msg = _base_message(subject=subject, recipient_email=recipient_email)
    msg["List-Unsubscribe"] = f"<{unsubscribe_url}>"
    msg["List-Unsubscribe-Post"] = "List-Unsubscribe=One-Click"
    personalized_html, personalized_text = personalize_newsletter_body(
        body_html, body_text, recipient_name=recipient_name,
        greeting_template=greeting_template,
    )
    msg.set_content(
        f"{personalized_text}\n\n{footer_text}\n\nUnsubscribe: {unsubscribe_url}".strip(),
        subtype="plain",
        charset="utf-8",
    )
    msg.add_alternative(
        render_newsletter_html(
            personalized_html,
            unsubscribe_url,
            preheader=preheader,
            header_html=header_html,
            footer_html=footer_html,
        ),
        subtype="html",
        charset="utf-8",
    )

    _send_message(msg)


def send_newsletter_test_email(
    *,
    subject: str,
    body_html: str,
    body_text: str,
    greeting_template: str = DEFAULT_NEWSLETTER_GREETING,
    preheader: str = "",
    header_html: str = "",
    footer_html: str = "",
    footer_text: str = "",
) -> None:
    recipient_email, recipient_name = get_newsletter_test_recipient()
    if not recipient_email:
        raise RuntimeError("Newsletter test recipient is not configured.")
    personalized_html, personalized_text = personalize_newsletter_body(
        body_html, body_text, recipient_name=recipient_name,
        greeting_template=greeting_template,
    )
    # A test uses the same rendering, with a fixed recipient and no live
    # unsubscribe action that could change a subscription while reviewing it.
    send_upload_notification_email(
        recipient_email=recipient_email,
        subject=f"[TEST] {subject}",
        body_html=personalized_html,
        body_text=personalized_text,
        preheader=preheader,
        header_html=header_html,
        footer_html=footer_html,
        footer_text=footer_text,
    )


def send_confirmation_email(
    *,
    recipient_email: str,
    recipient_name: str,
    confirm_token: str,
    unsubscribe_token: str,
    subject: str,
    body_html: str,
    body_text: str,
    header_html: str = "",
    footer_html: str = "",
    footer_text: str = "",
) -> None:
    confirm_path = url_for(
        "main.newsletter_confirm",
        token=confirm_token,
    )
    confirm_url = f"{_public_base_url()}{confirm_path}"
    html = body_html.replace("{{ confirm_url }}", confirm_url)
    text = body_text.replace("{{ confirm_url }}", confirm_url)
    # A double-opt-in request is transactional: the address is not subscribed
    # yet, so do not attach bulk-list unsubscribe headers. Those headers can
    # cause providers to classify the confirmation as promotional mail.
    msg = _base_message(subject=subject, recipient_email=recipient_email)
    msg["Auto-Submitted"] = "auto-generated"
    msg["X-Auto-Response-Suppress"] = "All"
    personalized_html, personalized_text = personalize_newsletter_body(
        html, text, recipient_name=recipient_name
    )
    msg.set_content(
        f"{personalized_text}\n\n{footer_text}".strip(),
        subtype="plain",
        charset="utf-8",
    )
    msg.add_alternative(
        render_newsletter_html(
            personalized_html,
            "",
            preheader="Confirm your Pabulib newsletter signup",
            header_html=header_html,
            footer_html=footer_html,
        ),
        subtype="html",
        charset="utf-8",
    )
    _send_message(msg)


def send_welcome_email(
    *,
    recipient_email: str,
    recipient_name: str,
    unsubscribe_token: str,
    subject: str,
    body_html: str,
    body_text: str,
    header_html: str = "",
    footer_html: str = "",
    footer_text: str = "",
) -> None:
    send_transactional_email(
        recipient_email=recipient_email,
        recipient_name=recipient_name,
        subject=subject,
        body_html=body_html,
        body_text=body_text,
        unsubscribe_token=unsubscribe_token,
        preheader="Welcome to the Pabulib newsletter",
        header_html=header_html,
        footer_html=footer_html,
        footer_text=footer_text,
    )


def send_transactional_email(
    *,
    recipient_email: str,
    recipient_name: str,
    subject: str,
    body_html: str,
    body_text: str,
    unsubscribe_token: str,
    preheader: str = "",
    header_html: str = "",
    footer_html: str = "",
    footer_text: str = "",
) -> None:
    unsubscribe_url = url_for(
        "main.newsletter_unsubscribe",
        token=unsubscribe_token,
        _external=True,
    )
    msg = _base_message(subject=subject, recipient_email=recipient_email)
    msg["List-Unsubscribe"] = f"<{unsubscribe_url}>"
    msg["List-Unsubscribe-Post"] = "List-Unsubscribe=One-Click"
    personalized_html, personalized_text = personalize_newsletter_body(
        body_html, body_text, recipient_name=recipient_name
    )
    msg.set_content(
        f"{personalized_text}\n\n{footer_text}\n\nUnsubscribe: {unsubscribe_url}".strip(),
        subtype="plain",
        charset="utf-8",
    )
    msg.add_alternative(
        render_newsletter_html(
            personalized_html,
            unsubscribe_url,
            preheader=preheader,
            header_html=header_html,
            footer_html=footer_html,
        ),
        subtype="html",
        charset="utf-8",
    )
    _send_message(msg)


def send_upload_notification_email(
    *,
    recipient_email: str,
    subject: str,
    body_html: str,
    body_text: str,
    preheader: str = "",
    header_html: str = "",
    footer_html: str = "",
    footer_text: str = "",
) -> None:
    msg = _base_message(subject=subject, recipient_email=recipient_email)
    msg.set_content(
        f"{body_text}\n\n{footer_text}".strip(),
        subtype="plain",
        charset="utf-8",
    )
    msg.add_alternative(
        render_newsletter_html(
            body_html,
            "",
            preheader=preheader,
            header_html=header_html,
            footer_html=footer_html,
        ),
        subtype="html",
        charset="utf-8",
    )
    _send_message(msg)


def send_new_subscriber_notification(
    *, admin_email: str, subscriber_email: str, subscriber_name: str, status: str
) -> None:
    recipients = [address for _name, address in getaddresses([admin_email]) if address]
    if not recipients:
        return

    msg = _base_message(
        subject="New Pabulib newsletter subscriber",
        recipient_email=", ".join(recipients),
    )
    msg.set_content(
        "\n".join(
            [
                "New Pabulib newsletter subscriber:",
                f"Name: {subscriber_name or '-'}",
                f"Email: {subscriber_email}",
                f"Status: {status}",
            ]
        ),
        subtype="plain",
        charset="utf-8",
    )
    _send_message(msg)


def send_unsubscribe_feedback_notification(
    *, admin_email: str, subscriber_email: str, subscriber_name: str, comment: str
) -> None:
    if not admin_email:
        return

    msg = _base_message(
        subject="Pabulib newsletter unsubscribe feedback",
        recipient_email=admin_email,
    )
    msg.set_content(
        "\n".join(
            [
                "Pabulib newsletter unsubscribe:",
                f"Name: {subscriber_name or '-'}",
                f"Email: {subscriber_email}",
                "",
                "Comment:",
                comment.strip() or "-",
            ]
        ),
        subtype="plain",
        charset="utf-8",
    )
    _send_message(msg)


def _login_if_needed(smtp: smtplib.SMTP, config: MailConfig) -> None:
    if config.username:
        smtp.login(config.username, config.password)


def build_plain_text(markdown_text: str) -> str:
    text = markdown_text or ""
    for token in ("#", "*", "`", ">"):
        text = text.replace(token, "")
    return "\n".join(line.strip() for line in text.splitlines()).strip()
