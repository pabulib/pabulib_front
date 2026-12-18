from __future__ import annotations

import json
import os
import re
import shutil
import tempfile
import threading
import uuid
import zipfile
import difflib
import hashlib
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from flask import (
    Blueprint,
    abort,
    current_app,
    jsonify,
    make_response,
    redirect,
    render_template,
    request,
    send_file,
    session,
    url_for,
)
from flask_limiter.util import get_remote_address
from itsdangerous import BadData, URLSafeTimedSerializer
from sqlalchemy import func
from werkzeug.security import check_password_hash
from werkzeug.utils import secure_filename

from .__init__ import limiter
from .db import get_session
from .models import (
    AdminUser,
    CheckerValidationCache,
    DownloadSnapshot,
    DownloadSnapshotFile,
    NewsletterIssue,
    NewsletterReminder,
    NewsletterSubscriber,
    NewsletterTemplate,
    PBCategory,
    PBBeneficiary,
    PBComment,
    PBFile,
    UploadMailLog,
)

NEWSLETTER_TEMPLATE_DEFAULTS = {
    "header": {
        "label": "Shared email header",
        "subject": "Email header",
        "body_markdown": "",
    },
    "footer": {
        "label": "Shared email footer",
        "subject": "Email footer",
        "body_markdown": (
            "You received this email because you signed up for the Pabulib newsletter.\n\n"
            "If you have any questions, you can reply to this email anytime.\n\n"
            "© Pabulib 2026"
        ),
    },
    "confirm": {
        "label": "Confirmation email",
        "subject": "Confirm your email address for Pabulib",
        "body_markdown": (
            "Thanks for signing up for Pabulib updates. Please confirm your email address \u2014 it only takes one click.\n\n"
            "[Confirm newsletter signup]({{ confirm_url }})\n\n"
            "We will not send you newsletter updates until your address is confirmed.\n\n"
            "_If you did not request this, you can safely ignore this email._"
        ),
    },
    "reminder": {
        "label": "Confirmation reminder",
        "subject": "Please confirm your Pabulib newsletter signup",
        "body_markdown": (
            "You signed up for the Pabulib newsletter, but your email address has not been confirmed yet. "
            "Until you confirm it, we cannot send you newsletter updates.\n\n"
            "[Confirm newsletter signup]({{ confirm_url }})\n\n"
            "If the first email did not arrive, please also check your spam or junk folder. "
            "If you did not request this subscription, you can ignore this message."
        ),
    },
    "welcome": {
        "label": "Welcome email",
        "subject": "Hurray! You are confirmed — welcome to Pabulib",
        "body_markdown": (
            "**Hurray — your subscription is confirmed!** We are glad you decided to join the Pabulib newsletter. We will keep the updates short and useful.\n\n"
            "### A quick snapshot of Pabulib right now\n\n"
            "Since 2020, we have been collecting and cleaning real-world participatory budgeting election data so researchers, city officials, and civic-tech communities can use it for free.\n\n"
            "| Files | Countries | Cities | Projects | Votes |\n"
            "| --- | --- | --- | --- | --- |\n"
            "| **{{ stats_files }}** | **{{ stats_countries }}** | **{{ stats_cities }}** | **{{ stats_projects }}** | **{{ stats_votes }}** |\n\n"
            "In future emails, you can expect notes about:\n\n"
            "- new datasets,\n"
            "- changes on the website,\n"
            "- tools and data format updates,\n"
            "- blog posts and articles about participatory budgeting.\n\n"
            "Happy to have you onboard!\n\n"
            "Cheers,\n\n"
            "Pabulib Team"
        ),
    },
    "upload_received": {
        "label": "Upload received email",
        "subject": "We received your Pabulib upload",
        "body_markdown": (
            "Hi {{ name }},\n\n"
            "Thank you for sending us {{ file_count }} {{ file_word }} for Pabulib.\n\n"
            "We have received your submission and will review it before publishing. "
            "We will let you know as soon as the review is complete.\n\n"
            "Files submitted:\n\n"
            "{{ file_list }}\n\n"
            "Best,\n\n"
            "Pabulib Team"
        ),
    },
    "upload_accepted": {
        "label": "Upload published email",
        "subject": "Your Pabulib upload has been published",
        "body_markdown": (
            "Hi {{ name }},\n\n"
            "Good news: we have just published {{ file_count }} {{ file_word }} from your submission.\n\n"
            "Files published:\n\n"
            "{{ file_list }}\n\n"
            "Thank you for helping Pabulib grow.\n\n"
            "Best,\n\n"
            "Pabulib Team"
        ),
    },
}


def _get_newsletter_template(session, key: str) -> NewsletterTemplate:
    defaults = NEWSLETTER_TEMPLATE_DEFAULTS[key]
    template = (
        session.query(NewsletterTemplate)
        .filter(NewsletterTemplate.key == key)
        .one_or_none()
    )
    if template is None:
        template = NewsletterTemplate(
            key=key,
            subject=defaults["subject"],
            body_markdown=defaults["body_markdown"],
        )
        session.add(template)
        session.flush()
    elif key == "confirm" and "### A quick snapshot of Pabulib right now" in template.body_markdown and "Pabulib just turned" in template.body_markdown:
        template.subject = defaults["subject"]
        template.body_markdown = defaults["body_markdown"]
    elif key == "welcome" and template.body_markdown.startswith("We are glad you decided") and "{{ stats_files }}" not in template.body_markdown:
        template.subject = defaults["subject"]
        template.body_markdown = defaults["body_markdown"]
    return template


_PABULIB_LAUNCH_YEAR = 2020


def _newsletter_stats_placeholders() -> Dict[str, str]:
    """Build {{ stats_* }} / {{ pabulib_age_years }} placeholders from live library stats."""
    try:
        totals, _series = _aggregate_statistics_cached()
    except Exception:
        totals = {}
    age_years = max(datetime.utcnow().year - _PABULIB_LAUNCH_YEAR, 0)
    return {
        "pabulib_age_years": str(age_years),
        "stats_files": _format_int(int(totals.get("total_files", 0) or 0)),
        "stats_countries": _format_int(int(totals.get("total_countries", 0) or 0)),
        "stats_cities": _format_int(int(totals.get("total_cities", 0) or 0)),
        "stats_projects": _format_int(int(totals.get("total_projects", 0) or 0)),
        "stats_votes": _format_int(int(totals.get("total_votes", 0) or 0)),
        "stats_selected": _format_int(int(totals.get("total_selected_projects", 0) or 0)),
    }


def _render_newsletter_template_text(text: str, *, name: str = "", extra: Optional[Dict[str, str]] = None) -> str:
    rendered = (text or "").replace("{{ name }}", name or "")
    for key, value in (extra or {}).items():
        rendered = rendered.replace("{{ " + key + " }}", value)
    return rendered


def _render_upload_template_text(
    text: str,
    *,
    file_count: int,
    file_names: list[str],
    name: str = "",
) -> str:
    file_word = "file" if file_count == 1 else "files"
    file_list = "\n".join(f"- {name}" for name in file_names if name) or "-"
    return (
        (text or "")
        .replace("{{ name }}", name or "")
        .replace("{{ file_count }}", str(file_count))
        .replace("{{ file_word }}", file_word)
        .replace("{{ file_list }}", file_list)
    )


def _decode_upload_mail_file_names(value: str | None) -> list[str]:
    if not value:
        return []
    try:
        data = json.loads(value)
        if isinstance(data, list):
            return [str(item) for item in data if item]
    except Exception:
        pass
    return [line.strip() for line in value.splitlines() if line.strip()]


def _record_upload_mail(
    *,
    event: str,
    recipient_email: str,
    subject: str,
    file_names: list[str],
    status: str,
    reason: str,
    recipient_name: str = "",
    error: str = "",
    admin_user_id: Optional[int] = None,
) -> None:
    try:
        with get_session() as s:
            s.add(
                UploadMailLog(
                    event=event,
                    recipient_email=recipient_email,
                    recipient_name=recipient_name or None,
                    subject=subject[:255],
                    file_count=len(file_names),
                    file_names=json.dumps(file_names),
                    status=status,
                    reason=reason[:255],
                    error=error or None,
                    sent_at=datetime.utcnow() if status == "sent" else None,
                    created_by_admin_id=admin_user_id,
                )
            )
    except Exception:
        current_app.logger.exception("Failed to record upload mail log")


def _send_upload_template_mail(
    *,
    event: str,
    recipient_email: str,
    file_names: list[str],
    reason: str,
    recipient_name: str = "",
    admin_user_id: Optional[int] = None,
) -> None:
    clean_names = [name for name in file_names if name]
    if not recipient_email or not clean_names:
        return
    display_name = recipient_name or "there"
    with get_session() as s:
        template = _get_newsletter_template(s, event)
        header_template = _get_newsletter_template(s, "header")
        footer_template = _get_newsletter_template(s, "footer")
        subject = _render_upload_template_text(
            template.subject,
            name=display_name,
            file_count=len(clean_names),
            file_names=clean_names,
        )
        body_markdown = _render_upload_template_text(
            template.body_markdown,
            name=display_name,
            file_count=len(clean_names),
            file_names=clean_names,
        )
        header_markdown = header_template.body_markdown
        footer_markdown = footer_template.body_markdown

    status = "sent"
    error = ""
    try:
        _send_upload_notification_email(
            recipient_email=recipient_email,
            subject=subject,
            body_html=_render_markdown(body_markdown),
            body_text=_newsletter_plain_text(body_markdown),
            preheader=subject,
            header_html=_render_markdown(header_markdown),
            footer_html=_render_markdown(footer_markdown),
            footer_text=_newsletter_plain_text(footer_markdown),
        )
    except Exception as exc:
        status = "failed"
        error = str(exc)
        current_app.logger.warning(
            "Upload mail %s to %s failed: %s",
            event,
            recipient_email,
            exc,
        )

    _record_upload_mail(
        event=event,
        recipient_email=recipient_email,
        recipient_name=recipient_name,
        subject=subject,
        file_names=clean_names,
        status=status,
        reason=reason,
        error=error,
        admin_user_id=admin_user_id,
    )
from .services.blog_service import (
    BlogPostEditConflict,
    get_blog_post as _get_blog_post,
    list_blog_posts as _list_blog_posts,
    save_blog_post,
    set_blog_post_draft,
    _render_markdown as _render_markdown,
)
from .services import export_service, pb_service
from .services.newsletter_service import (
    DEFAULT_NEWSLETTER_GREETING,
    build_plain_text as _newsletter_plain_text,
    get_newsletter_test_recipient as _get_newsletter_test_recipient,
    is_mail_configured as _newsletter_mail_configured,
    personalize_newsletter_body as _personalize_newsletter_body,
    send_newsletter_email as _send_newsletter_email,
    send_newsletter_test_email as _send_newsletter_test_email,
    send_confirmation_email as _send_confirmation_email,
    send_upload_notification_email as _send_upload_notification_email,
)
from .services.pb_service import aggregate_statistics_cached as _aggregate_statistics_cached
from .services.pb_service import get_comment_usages as _get_comment_usages
from .services.visualization_service import get_or_compute_visualization_data
from .services.snapshot_service import (
    add_link_to_existing_zip,
    create_download_snapshot,
    create_snapshot_for_cache_file,
)
from .utils.formatting import format_budget as _format_budget
from .utils.formatting import format_int as _format_int
from .utils.formatting import format_vote_length as _format_vote_length
from .utils.filename_normalization import normalize_storage_filename
from .utils.load_pb_file import parse_pb_lines as _parse_pb_lines
from .utils.pb_utils import build_group_key as _build_group_key
from .utils.pb_utils import parse_pb_to_tile as _parse_pb_to_tile
from .utils.pb_utils import pb_depreciated_folder as _pb_depr_folder
from .utils.pb_utils import pb_folder as _pb_folder
from .utils.security import (
    get_admin_csrf_token,
    has_valid_admin_csrf_token,
    is_safe_redirect_target,
    log_security_event,
    rotate_admin_csrf_token,
)
from .utils.upload_security import (
    admin_waiting_room_dir,
    detect_formula_injection_cells,
    inspect_uploaded_file,
    is_safe_regular_file,
)
from .utils.webpage_name_batch import (
    BatchFileWebpageInfo,
    collisions_to_payload as _collisions_to_payload,
    find_webpage_name_collisions as _find_webpage_name_collisions,
    format_webpage_name_collision_message as _format_webpage_name_collision_message,
)
from .utils.validation import (
    count_issues,
    format_validation_summary,
    get_checker_version,
    validate_pb_file,
)

# --- Upload Settings (stored locally in temp folder) -------------------------

SETTINGS_FILENAME = ".upload_settings.json"


def _load_upload_settings() -> dict:
    """Load upload settings from a small JSON file in the temp uploads dir.
    Defaults: max_file_mb=10, max_batch=100
    """
    tmp = _tmp_upload_dir()
    p = tmp / SETTINGS_FILENAME
    defaults = {"max_file_mb": 10, "max_batch": 100}
    try:
        if p.exists():
            with open(p, "r") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    # basic sanitization
                    max_file_mb = int(data.get("max_file_mb", defaults["max_file_mb"]))
                    max_batch = int(data.get("max_batch", defaults["max_batch"]))
                    return {
                        "max_file_mb": max(1, min(1024, max_file_mb)),
                        "max_batch": max(1, min(10000, max_batch)),
                    }
    except Exception:
        pass
    return defaults


def _save_upload_settings(new_settings: dict) -> None:
    tmp = _tmp_upload_dir()
    p = tmp / SETTINGS_FILENAME
    tmp.mkdir(parents=True, exist_ok=True)
    data = _load_upload_settings()
    data.update(
        {
            "max_file_mb": int(new_settings.get("max_file_mb", data["max_file_mb"])),
            "max_batch": int(new_settings.get("max_batch", data["max_batch"])),
        }
    )
    # enforce bounds
    data["max_file_mb"] = max(1, min(1024, data["max_file_mb"]))
    data["max_batch"] = max(1, min(10000, data["max_batch"]))
    try:
        with open(p, "w") as f:
            json.dump(data, f)
    except Exception:
        pass


bp = Blueprint(
    "admin",
    __name__,
    template_folder="templates",
    static_folder="static",
    static_url_path="/static",
)

# Max accepted size of a single PB upload (10 MB)
MAX_PB_FILE_SIZE = 10 * 1024 * 1024

# Note: Frontend enforces a client-side batch size limit with a simple alert.


def _admin_list_limit(env_name: str, default: int = 250, *, maximum: int = 1000) -> int:
    try:
        value = int(os.environ.get(env_name, str(default)))
    except ValueError:
        value = default
    return max(50, min(value, maximum))


@bp.before_request
def _require_admin_login():
    # Allow login page and static files under this blueprint
    if request.endpoint in {"admin.login"}:
        if request.method == "POST" and not has_valid_admin_csrf_token():
            log_security_event(
                current_app.logger,
                "admin_csrf_rejected",
                endpoint=request.path,
                remote_addr=get_remote_address(),
            )
            abort(400, description="Invalid security token.")
        get_admin_csrf_token()
        return None
    # Some servers may resolve static as 'admin.static'
    if request.endpoint and request.endpoint.startswith("admin.static"):
        return None
    # Only guard /admin* routes for this blueprint
    if request.path.startswith("/admin"):
        if not session.get("admin_user_id"):
            nxt = request.url
            return redirect(url_for("admin.login", next=nxt))
        if request.method in {"POST", "PUT", "PATCH", "DELETE"} and not has_valid_admin_csrf_token():
            log_security_event(
                current_app.logger,
                "admin_csrf_rejected",
                admin_user_id=session.get("admin_user_id"),
                endpoint=request.path,
                remote_addr=get_remote_address(),
            )
            abort(400, description="Invalid security token.")
    return None


@bp.route("/admin/login", methods=["GET", "POST"])
def login():
    error: Optional[str] = None
    username = ""
    remember = False
    if request.method == "POST":
        username = (request.form.get("username") or "").strip()
        password = request.form.get("password") or ""
        remember = request.form.get("remember") == "1"
        if not username or not password:
            error = "Username and password are required."
        else:
            user_id: Optional[int] = None
            pwd_hash: Optional[str] = None
            with get_session() as s:
                row = (
                    s.query(AdminUser.id, AdminUser.password_hash)
                    .filter(
                        AdminUser.username == username, AdminUser.is_active == True
                    )  # noqa: E712
                    .one_or_none()
                )
                if row is not None:
                    user_id, pwd_hash = row
            if (
                not user_id
                or not pwd_hash
                or not check_password_hash(pwd_hash, password)
            ):
                error = "Invalid credentials."
                log_security_event(
                    current_app.logger,
                    "admin_login_failed",
                    username=username,
                    remote_addr=get_remote_address(),
                )
            else:
                session.clear()
                session["admin_user_id"] = int(user_id)
                session.permanent = remember
                rotate_admin_csrf_token()
                # Redirect to next or dashboard
                dest = request.args.get("next") or url_for("admin.admin_dashboard")
                if not is_safe_redirect_target(dest):
                    dest = url_for("admin.admin_dashboard")
                log_security_event(
                    current_app.logger,
                    "admin_login_succeeded",
                    admin_user_id=int(user_id),
                    username=username,
                    remote_addr=get_remote_address(),
                )
                return redirect(dest)
    get_admin_csrf_token()
    return render_template(
        "admin/login.html",
        error=error,
        username=username,
        remember=remember,
        remember_days=current_app.config["ADMIN_REMEMBER_DAYS"],
    )


@bp.route("/admin/logout")
def logout():
    log_security_event(
        current_app.logger,
        "admin_logout",
        admin_user_id=session.get("admin_user_id"),
        remote_addr=get_remote_address(),
    )
    session.pop("admin_user_id", None)
    session.pop("admin_csrf_token", None)
    return redirect(url_for("admin.login"))


@bp.route("/admin")
def admin_dashboard():
    # Fetch only columns rendered by the dashboard. Loading full PBFile rows pulls
    # large text fields for every current file and makes /admin noticeably slower.
    show_all = request.args.get("all") in {"1", "true", "True"}
    dashboard_limit = _admin_list_limit("ADMIN_DASHBOARD_LIMIT")

    with get_session() as s:
        base_query = s.query(PBFile).filter(PBFile.is_current == True)  # noqa: E712
        total_count = base_query.count()

        query = (
            s.query(
                PBFile.id,
                PBFile.file_name,
                PBFile.path,
                PBFile.country,
                PBFile.unit,
                PBFile.instance,
                PBFile.subunit,
                PBFile.year,
                PBFile.file_mtime,
                PBFile.ingested_at,
                PBFile.webpage_name,
                PBFile.vote_type,
            )
            .filter(PBFile.is_current == True)  # noqa: E712
            .order_by(PBFile.file_mtime.desc())
        )
        if not show_all:
            query = query.limit(dashboard_limit)
        rows = query.all()

        # Convert to plain dicts so templates don't rely on active DB session
        files: List[Dict[str, Any]] = [
            {
                "id": r.id,
                "file_name": r.file_name,
                "path": r.path,
                "country": r.country,
                "unit": r.unit,
                "instance": r.instance,
                "subunit": r.subunit,
                "year": r.year,
                "file_mtime": r.file_mtime,
                "ingested_at": r.ingested_at,
                "webpage_name": r.webpage_name,
                "vote_type": r.vote_type,
            }
            for r in rows
        ]

    # Optional banner message
    msg = request.args.get("message")
    succ = request.args.get("success")
    success: Optional[bool] = None
    if succ is not None:
        success = succ in {"1", "true", "True"}

    return render_template(
        "admin/admin_dashboard.html",
        files=files,
        count=total_count,
        showing_count=len(files),
        dashboard_limit=dashboard_limit,
        show_all_files=show_all,
        message=msg,
        success=success,
    )


def _load_db_validation_cache(
    row: PBFile,
    cache_row: Optional[CheckerValidationCache],
) -> Optional[Dict[str, Any]]:
    if cache_row is None:
        return None
    if cache_row.file_mtime != row.file_mtime:
        return None

    file_path = Path(row.path)
    if not file_path.exists() or not file_path.is_file():
        return None

    try:
        data = json.loads(cache_row.validation_json)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _upsert_db_validation_cache(
    s,
    row: PBFile,
    validation: Dict[str, Any],
    checker_status: str,
    error_count: int,
    warning_count: int,
) -> CheckerValidationCache:
    cache_row = (
        s.query(CheckerValidationCache)
        .filter(CheckerValidationCache.file_id == row.id)
        .one_or_none()
    )
    if cache_row is None:
        cache_row = CheckerValidationCache(file_id=row.id)
        s.add(cache_row)

    checker_version = None
    try:
        checker_version = get_checker_version()
    except Exception:
        checker_version = None

    cache_row.validation_json = json.dumps(validation)
    cache_row.checker_status = checker_status
    cache_row.error_count = int(error_count)
    cache_row.warning_count = int(warning_count)
    cache_row.file_mtime = row.file_mtime
    cache_row.checker_version = checker_version
    cache_row.checked_at = datetime.utcnow()
    return cache_row


def _checker_status_from_validation(validation: Optional[Dict[str, Any]]) -> str:
    if not validation:
        return "unchecked"
    if validation.get("error_message"):
        return "failed"
    issue_counts = count_issues(validation)
    if issue_counts["errors"] > 0:
        return "errors"
    if issue_counts["warnings"] > 0:
        return "warnings"
    return "correct"


def _checker_status_label(status: str) -> str:
    return {
        "unchecked": "Not checked",
        "correct": "Correct",
        "warnings": "Warnings",
        "errors": "Errors",
        "failed": "Check failed",
    }.get(status, "Unknown")


def _checker_summary(results: List[Dict[str, Any]]) -> Dict[str, int]:
    summary = {
        "total": len(results),
        "checked": 0,
        "correct": 0,
        "warnings": 0,
        "errors": 0,
        "failed": 0,
        "unchecked": 0,
    }
    for result in results:
        status = result.get("checker_status") or "unchecked"
        if status == "unchecked":
            summary["unchecked"] += 1
            continue
        summary["checked"] += 1
        if status in summary:
            summary[status] += 1
    return summary


_CHECKER_JOB_LOCK = threading.Lock()
_CHECKER_JOBS: Dict[str, Dict[str, Any]] = {}
_CHECKER_ACTIVE_TOKEN: Optional[str] = None


def _checker_jobs_dir() -> Path:
    # Keep checker background job artifacts in system temp.
    d = Path(tempfile.gettempdir()) / "pabulib_checker_jobs"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _checker_write_progress(token: str, data: Dict[str, Any]) -> None:
    try:
        p = _checker_jobs_dir() / f"{token}.json"
        with p.open("w", encoding="utf-8") as f:
            json.dump(data, f)
    except Exception:
        pass


def _checker_read_progress(token: str) -> Optional[Dict[str, Any]]:
    p = _checker_jobs_dir() / f"{token}.json"
    if not p.exists():
        return None
    try:
        with p.open("r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _checker_cleanup_jobs(max_age_seconds: int = 60 * 60 * 6) -> None:
    try:
        now = datetime.utcnow().timestamp()
        for fp in _checker_jobs_dir().glob("*"):
            try:
                if not fp.exists():
                    continue
                age = now - fp.stat().st_mtime
                if age > max_age_seconds and fp.is_file():
                    fp.unlink(missing_ok=True)
            except Exception:
                continue
    except Exception:
        pass


def _checker_validate_background(token: str, file_ids: Optional[List[int]], force: bool) -> None:
    results: List[Dict[str, Any]] = []
    try:
        with get_session() as s:
            query = (
                s.query(PBFile)
                .filter(PBFile.is_current == True)  # noqa: E712
                .order_by(PBFile.file_name.asc())
            )
            if file_ids is not None:
                rows: List[PBFile] = query.filter(PBFile.id.in_(file_ids)).all()
            else:
                rows = query.all()

            total = len(rows)
            progress: Dict[str, Any] = {
                "token": token,
                "total": total,
                "current": 0,
                "percent": 0,
                "status": "running",
                "current_name": None,
                "done": False,
                "error": None,
                "seq": 0,
                "updates": [],
                "summary": {
                    "total": total,
                    "checked": 0,
                    "correct": 0,
                    "warnings": 0,
                    "errors": 0,
                    "failed": 0,
                    "unchecked": 0,
                },
            }
            _checker_write_progress(token, progress)

            for idx, row in enumerate(rows, start=1):
                progress.update(
                    {
                        "current_name": row.file_name,
                        "current": idx - 1,
                        "percent": int(((idx - 1) / max(1, total)) * 100),
                    }
                )
                _checker_write_progress(token, progress)

                result = _validate_current_file_record(s, row, force=force)
                results.append(result)

                seq = int(progress.get("seq") or 0) + 1
                progress["seq"] = seq
                progress["updates"] = [{"seq": seq, "result": result}]

                progress["summary"] = _checker_summary(results)
                progress.update(
                    {
                        "current": idx,
                        "percent": int((idx / max(1, total)) * 100),
                    }
                )
                _checker_write_progress(token, progress)

            progress.update(
                {
                    "done": True,
                    "status": "ready",
                    "current_name": None,
                    "percent": 100,
                    "summary": _checker_summary(results),
                }
            )
            _checker_write_progress(token, progress)

            with _CHECKER_JOB_LOCK:
                _CHECKER_JOBS[token] = {
                    "finished_at": datetime.utcnow().isoformat(),
                    "total": total,
                    "summary": progress.get("summary") or {},
                }
    except Exception as e:
        progress = {
            "token": token,
            "total": len(results),
            "current": len(results),
            "percent": 0,
            "status": "error",
            "current_name": None,
            "done": False,
            "error": f"Checker job error: {e}",
            "seq": 0,
            "updates": [],
            "summary": _checker_summary(results),
        }
        _checker_write_progress(token, progress)
    finally:
        global _CHECKER_ACTIVE_TOKEN
        with _CHECKER_JOB_LOCK:
            if _CHECKER_ACTIVE_TOKEN == token:
                _CHECKER_ACTIVE_TOKEN = None


def _serialize_checker_file_row(
    row: PBFile,
    comments: Optional[List[str]] = None,
    cache_row: Optional[CheckerValidationCache] = None,
) -> Dict[str, Any]:
    validation = _load_db_validation_cache(row, cache_row)
    checker_status = _checker_status_from_validation(validation)
    issue_counts = count_issues(validation) if validation else {"errors": 0, "warnings": 0}
    cached_at = None
    if validation and cache_row and cache_row.checked_at:
        try:
            cached_at = cache_row.checked_at.strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            cached_at = None

    display_parts = [row.country, row.unit, row.instance, row.subunit]
    display_name = " ".join(str(part).strip() for part in display_parts if str(part or "").strip())
    if not display_name:
        display_name = (row.webpage_name or "").strip()
    if not display_name:
        display_name = Path(row.file_name).stem.replace("_", " ")

    return {
        "id": row.id,
        "file_name": row.file_name,
        "display_name": display_name,
        "path": row.path,
        "country": row.country,
        "unit": row.unit,
        "instance": row.instance,
        "subunit": row.subunit,
        "year": row.year,
        "file_mtime": row.file_mtime,
        "ingested_at": row.ingested_at,
        "webpage_name": row.webpage_name,
        "vote_type": row.vote_type,
        "validation_summary": format_validation_summary(validation) if validation else None,
        "validation": validation,
        "checker_status": checker_status,
        "checker_status_label": _checker_status_label(checker_status),
        "error_count": issue_counts["errors"],
        "warning_count": issue_counts["warnings"],
        "checked_at": cached_at,
        "comments": comments or [],
        "comment_count": len(comments or []),
    }


def _current_checker_files(*, limit: Optional[int] = None) -> List[Dict[str, Any]]:
    with get_session() as s:
        query = (
            s.query(
                PBFile.id,
                PBFile.file_name,
                PBFile.path,
                PBFile.country,
                PBFile.unit,
                PBFile.instance,
                PBFile.subunit,
                PBFile.year,
                PBFile.file_mtime,
                PBFile.ingested_at,
                PBFile.webpage_name,
                PBFile.vote_type,
            )
            .filter(PBFile.is_current == True)  # noqa: E712
            .order_by(PBFile.file_name.asc())
        )
        if limit is not None:
            query = query.limit(limit)
        rows = query.all()
        ids = [row.id for row in rows]
        comments_map: Dict[int, List[str]] = {}
        if ids:
            comment_rows = (
                s.query(PBComment.file_id, PBComment.text)
                .filter(PBComment.file_id.in_(ids), PBComment.is_active == True)  # noqa: E712
                .order_by(PBComment.file_id.asc(), PBComment.idx.asc())
                .all()
            )
            for file_id, text in comment_rows:
                comments_map.setdefault(int(file_id), []).append(str(text or ""))

        cache_map: Dict[int, CheckerValidationCache] = {}
        if ids:
            cache_rows: List[CheckerValidationCache] = (
                s.query(CheckerValidationCache)
                .filter(CheckerValidationCache.file_id.in_(ids))
                .all()
            )
            cache_map = {int(r.file_id): r for r in cache_rows}

        return [
            _serialize_checker_file_row(
                row,
                comments=comments_map.get(row.id, []),
                cache_row=cache_map.get(row.id),
            )
            for row in rows
        ]


def _validate_current_file_record(s, row: PBFile, *, force: bool = False) -> Dict[str, Any]:
    file_path = Path(row.path)
    cache_row = None
    validated_now = False
    if not force:
        cache_row = (
            s.query(CheckerValidationCache)
            .filter(CheckerValidationCache.file_id == row.id)
            .one_or_none()
        )
    validation = _load_db_validation_cache(row, cache_row)

    if not file_path.exists() or not file_path.is_file():
        validation = {
            "valid": False,
            "errors": None,
            "warnings": None,
            "error_message": "File not found on disk.",
        }
        validated_now = True
    elif validation is None:
        validation = validate_pb_file(file_path)
        validated_now = True

    issue_counts = count_issues(validation)
    checker_status = _checker_status_from_validation(validation)
    if validated_now or cache_row is None:
        cache_row = _upsert_db_validation_cache(
            s,
            row,
            validation,
            checker_status,
            issue_counts["errors"],
            issue_counts["warnings"],
        )
        s.flush()

    checked_at = None
    if cache_row and cache_row.checked_at:
        checked_at = cache_row.checked_at.strftime("%Y-%m-%d %H:%M:%S")

    display_parts = [row.country, row.unit, row.instance, row.subunit]
    display_name = " ".join(str(part).strip() for part in display_parts if str(part or "").strip())
    if not display_name:
        display_name = (row.webpage_name or "").strip()
    if not display_name:
        display_name = Path(row.file_name).stem.replace("_", " ")

    return {
        "id": row.id,
        "file_name": row.file_name,
        "title": display_name,
        "display_name": display_name,
        "path": row.path,
        "country": row.country or "",
        "unit": row.unit or "",
        "year": row.year,
        "vote_type": row.vote_type or "",
        "validation": validation,
        "validation_summary": format_validation_summary(validation),
        "checker_status": checker_status,
        "checker_status_label": _checker_status_label(checker_status),
        "error_count": issue_counts["errors"],
        "warning_count": issue_counts["warnings"],
        "checked_at": checked_at,
    }


@bp.get("/admin/checker")
def admin_checker():
    show_all = request.args.get("all") in {"1", "true", "True"}
    checker_limit = _admin_list_limit("ADMIN_CHECKER_LIMIT")
    with get_session() as s:
        total_count = (
            s.query(func.count(PBFile.id))
            .filter(PBFile.is_current == True)  # noqa: E712
            .scalar()
            or 0
        )
    files = _current_checker_files(limit=None if show_all else checker_limit)
    checker_version = None
    try:
        checker_version = get_checker_version()
    except Exception:
        checker_version = None

    return render_template(
        "admin/checker.html",
        files=files,
        count=total_count,
        showing_count=len(files),
        checker_limit=checker_limit,
        show_all_files=show_all,
        checker_version=checker_version,
        summary=_checker_summary(files),
    )


@bp.post("/admin/checker/validate_single")
def admin_checker_validate_single():
    if not request.is_json:
        return jsonify({"error": "JSON required"}), 400

    payload = request.get_json(silent=True) or {}
    file_id = payload.get("id")
    force = bool(payload.get("force"))

    try:
        file_id = int(file_id)
    except (TypeError, ValueError):
        return jsonify({"error": "Invalid file id"}), 400

    with get_session() as s:
        row = (
            s.query(PBFile)
            .filter(PBFile.id == file_id, PBFile.is_current == True)  # noqa: E712
            .one_or_none()
        )
        if row is None:
            return jsonify({"error": "File not found"}), 404
        result = _validate_current_file_record(s, row, force=force)

    return jsonify({"ok": True, "result": result})


@bp.post("/admin/checker/validate")
def admin_checker_validate():
    if not request.is_json:
        return jsonify({"error": "JSON required"}), 400

    payload = request.get_json(silent=True) or {}
    file_ids = payload.get("ids") or []
    run_all = bool(payload.get("all"))
    force = bool(payload.get("force"))

    with get_session() as s:
        query = (
            s.query(PBFile)
            .filter(PBFile.is_current == True)  # noqa: E712
            .order_by(PBFile.file_name.asc())
        )
        if run_all:
            rows = query.all()
        else:
            try:
                normalized_ids = [int(v) for v in file_ids]
            except (TypeError, ValueError):
                return jsonify({"error": "Invalid file ids"}), 400
            if not normalized_ids:
                return jsonify({"error": "No files selected"}), 400
            rows = query.filter(PBFile.id.in_(normalized_ids)).all()

        results = [_validate_current_file_record(s, row, force=force) for row in rows]

    return jsonify(
        {
            "ok": True,
            "results": results,
            "summary": _checker_summary(results),
            "total": len(results),
        }
    )


@bp.post("/admin/checker/validate/start")
def admin_checker_validate_start():
    if not request.is_json:
        return jsonify({"error": "JSON required"}), 400

    _checker_cleanup_jobs()
    payload = request.get_json(silent=True) or {}
    file_ids = payload.get("ids") or []
    run_all = bool(payload.get("all"))
    force = bool(payload.get("force"))

    normalized_ids: Optional[List[int]] = None
    if not run_all:
        try:
            normalized_ids = [int(v) for v in file_ids]
        except (TypeError, ValueError):
            return jsonify({"error": "Invalid file ids"}), 400
        if not normalized_ids:
            return jsonify({"error": "No files selected"}), 400

    token = uuid.uuid4().hex
    global _CHECKER_ACTIVE_TOKEN
    with _CHECKER_JOB_LOCK:
        if _CHECKER_ACTIVE_TOKEN:
            active_progress = _checker_read_progress(_CHECKER_ACTIVE_TOKEN)
            if active_progress and not active_progress.get("done"):
                return (
                    jsonify(
                        {
                            "error": "Another checker run is already in progress. Please wait until it finishes.",
                        }
                    ),
                    409,
                )
        _CHECKER_ACTIVE_TOKEN = token

    _checker_write_progress(
        token,
        {
            "token": token,
            "total": 0,
            "current": 0,
            "percent": 0,
            "status": "queued",
            "current_name": None,
            "done": False,
            "error": None,
            "seq": 0,
            "updates": [],
            "summary": {
                "total": 0,
                "checked": 0,
                "correct": 0,
                "warnings": 0,
                "errors": 0,
                "failed": 0,
                "unchecked": 0,
            },
        },
    )

    t = threading.Thread(
        target=_checker_validate_background,
        args=(token, None if run_all else normalized_ids, force),
        daemon=True,
    )
    t.start()

    return jsonify(
        {
            "ok": True,
            "token": token,
            "progress_url": url_for("admin.admin_checker_validate_progress", token=token),
        }
    )


@bp.get("/admin/checker/validate/progress/<token>")
def admin_checker_validate_progress(token: str):
    data = _checker_read_progress(token)
    if not data:
        return jsonify({"ok": False, "error": "Not found"}), 404
    return jsonify({"ok": True, **data})


@bp.get("/admin/links")
def admin_links():
    """List all permanent download links (snapshots) with minimal useful info."""
    show_all = request.args.get("all") in {"1", "true", "True"}
    links_limit = _admin_list_limit("ADMIN_LINKS_LIMIT", default=200, maximum=1000)
    with get_session() as s:
        total_count = s.query(func.count(DownloadSnapshot.snapshot_id)).scalar() or 0
        rows = (
            s.query(
                DownloadSnapshot.snapshot_id,
                DownloadSnapshot.download_name,
                DownloadSnapshot.created_at,
                DownloadSnapshot.is_active,
            )
            .order_by(DownloadSnapshot.created_at.desc())
        )
        if not show_all:
            rows = rows.limit(links_limit)
        rows = rows.all()

        snapshot_ids = [r[0] for r in rows]
        file_counts: Dict[str, int] = {}
        if snapshot_ids:
            count_rows = (
                s.query(
                    DownloadSnapshotFile.snapshot_id,
                    func.count(DownloadSnapshotFile.id),
                )
                .filter(DownloadSnapshotFile.snapshot_id.in_(snapshot_ids))
                .group_by(DownloadSnapshotFile.snapshot_id)
                .all()
            )
            file_counts = {str(snapshot_id): int(count or 0) for snapshot_id, count in count_rows}

    links = [
        {
            "snapshot_id": r[0],
            "download_name": r[1],
            "created_at": r[2],
            "is_active": bool(r[3]),
            "file_count": file_counts.get(str(r[0]), 0),
        }
        for r in rows
    ]

    return render_template(
        "admin/links.html",
        links=links,
        count=total_count,
        showing_count=len(links),
        links_limit=links_limit,
        show_all_links=show_all,
    )


def _newsletter_composition() -> dict:
    return {
        **{
            key: (request.form.get(key) or "").strip()
            for key in ("subject", "preheader", "body_markdown", "source_blog_slug")
        },
        "greeting_template": request.form.get(
            "greeting_template", DEFAULT_NEWSLETTER_GREETING
        ).strip(),
    }


def _newsletter_test_serializer() -> URLSafeTimedSerializer:
    return URLSafeTimedSerializer(
        current_app.config["SECRET_KEY"], salt="newsletter-test-approval"
    )


def _newsletter_test_digest(form: dict, header: str, footer: str) -> str:
    content = json.dumps(
        {**form, "header": header, "footer": footer}, sort_keys=True
    )
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


@bp.post("/admin/newsletter/test")
def admin_newsletter_test():
    form = _newsletter_composition()
    if not form["subject"] or not form["body_markdown"]:
        return jsonify(ok=False, message="Subject and body are required."), 400
    if len(form["greeting_template"]) > 255:
        return jsonify(ok=False, message="Greeting must be 255 characters or fewer."), 400
    test_email, _test_name = _get_newsletter_test_recipient()
    if not test_email:
        return jsonify(ok=False, message="Newsletter test recipient is not configured."), 503
    if not _newsletter_mail_configured():
        return jsonify(ok=False, message="SMTP is not configured."), 503

    with get_session() as s:
        header = _get_newsletter_template(s, "header").body_markdown
        footer = _get_newsletter_template(s, "footer").body_markdown
        body_html = _render_markdown(form["body_markdown"])
        try:
            _send_newsletter_test_email(
                subject=form["subject"],
                body_html=body_html,
                body_text=_newsletter_plain_text(form["body_markdown"]),
                greeting_template=form["greeting_template"],
                preheader=form["preheader"],
                header_html=_render_markdown(header),
                footer_html=_render_markdown(footer),
                footer_text=_newsletter_plain_text(footer),
            )
        except Exception:
            current_app.logger.exception("newsletter_test_send_failed")
            return jsonify(
                ok=False, message="The test email could not be sent. Your editor has been kept open."
            ), 502

        issue = NewsletterIssue(
            **form,
            body_html=body_html,
            status="test",
            created_by_admin_id=session["admin_user_id"],
        )
        s.add(issue)
        s.flush()
        test_token = _newsletter_test_serializer().dumps({
            "issue_id": issue.id,
            "admin_id": session["admin_user_id"],
            "digest": _newsletter_test_digest(form, header, footer),
        })

    return jsonify(
        ok=True,
        message=f"Test sent to {test_email}. Check your inbox, then click Looks good.",
        test_token=test_token,
    )


def _admin_blog_response(template: str, status: int = 200, **context):
    response = make_response(render_template(template, **context), status)
    response.headers["Cache-Control"] = "private, no-store"
    response.headers["X-Robots-Tag"] = "noindex, nofollow"
    return response


@bp.route("/admin/blog")
def admin_blog():
    return _admin_blog_response(
        "admin/blog.html", posts=_list_blog_posts(include_drafts=True)
    )


@bp.route("/admin/blog/<slug>/preview")
def admin_blog_preview(slug: str):
    post = _get_blog_post(slug, include_drafts=True)
    if post is None:
        abort(404)
    return _admin_blog_response("admin/blog_preview.html", post=post)


@bp.route("/admin/blog/<slug>/edit", methods=["GET", "POST"])
def admin_blog_edit(slug: str):
    post = _get_blog_post(slug, include_drafts=True)
    if post is None:
        abort(404)

    content = post.source_path.read_text(encoding="utf-8")
    error = None
    status = 200
    expected_version = post.edit_version
    if request.method == "POST":
        expected_version = request.form.get("version", "")
        if "content" not in request.form:
            abort(400)
        content = request.form["content"]
        try:
            edited = save_blog_post(slug, content, expected_version)
        except BlogPostEditConflict as exc:
            error, status = str(exc), 409
        except ValueError as exc:
            error, status = str(exc), 400
        except OSError:
            current_app.logger.exception("Could not save blog post %s", slug)
            error, status = "Could not save the post to disk.", 500
        else:
            return redirect(url_for("admin.admin_blog_edit", slug=edited.slug, saved=1))

    return _admin_blog_response(
        "admin/blog_editor.html", status, post=post, content=content,
        version=expected_version, error=error,
        saved=request.args.get("saved") == "1",
        csrf_token=get_admin_csrf_token(),
    )


@bp.route("/admin/blog/<slug>/status", methods=["POST"])
def admin_blog_status(slug: str):
    post = _get_blog_post(slug, include_drafts=True)
    if post is None:
        abort(404)
    action = request.form.get("action")
    if action not in {"publish", "unpublish"}:
        abort(400)
    try:
        set_blog_post_draft(slug, action == "unpublish", request.form.get("version", ""))
    except BlogPostEditConflict as exc:
        error, status = str(exc), 409
    except ValueError as exc:
        error, status = str(exc), 400
    except OSError:
        current_app.logger.exception("Could not change blog post status %s", slug)
        error, status = "Could not change the post status on disk.", 500
    else:
        return redirect(url_for("admin.admin_blog_edit", slug=slug, saved=1))
    post = _get_blog_post(slug, include_drafts=True)
    if post is None:
        abort(404)
    return _admin_blog_response(
        "admin/blog_editor.html", status, post=post,
        content=post.source_path.read_text(encoding="utf-8"),
        version=post.edit_version, error=error, saved=False,
        csrf_token=get_admin_csrf_token(),
    )


@bp.route("/admin/newsletter", methods=["GET", "POST"])
def admin_newsletter():
    message = (request.args.get("message") or "").strip()
    success = (request.args.get("success") or "").strip()
    active_tab = (request.args.get("tab") or "subscribers").strip()
    if active_tab not in {"compose", "sends", "subscribers", "templates"}:
        active_tab = "compose"
    posts = _list_blog_posts()
    selected_slug = (request.args.get("blog_slug") or "").strip()
    selected_post = (
        _get_blog_post(selected_slug) if selected_slug else (posts[0] if posts else None)
    )

    form = {
        "subject": (
            f"Pabulib news: {selected_post.title}"
            if selected_post
            else "Pabulib newsletter"
        ),
        "preheader": selected_post.summary if selected_post else "Latest news from Pabulib.",
        "greeting_template": DEFAULT_NEWSLETTER_GREETING,
        "body_markdown": selected_post.body_markdown if selected_post else "",
        "source_blog_slug": selected_post.slug if selected_post else "",
    }

    if request.method == "POST":
        ajax = request.headers.get("X-Requested-With") == "fetch"
        action = (request.form.get("action") or "draft").strip()
        if action not in {"draft", "send"}:
            return jsonify(ok=False, message="Unknown newsletter action."), 400
        composition = _newsletter_composition()
        subject = composition["subject"]
        preheader = composition["preheader"]
        greeting_template = composition["greeting_template"]
        if len(greeting_template) > 255:
            return jsonify(ok=False, message="Greeting must be 255 characters or fewer."), 400
        body_markdown = composition["body_markdown"]
        source_blog_slug = composition["source_blog_slug"] or None
        selected_recipient_ids = {
            int(value)
            for value in request.form.getlist("recipient_ids")
            if (value or "").isdigit()
        }
        form.update(
            {
                "subject": subject,
                "preheader": preheader,
                "greeting_template": greeting_template,
                "body_markdown": body_markdown,
                "source_blog_slug": source_blog_slug or "",
            }
        )

        if not subject or not body_markdown:
            if ajax:
                return jsonify(ok=False, message="Subject and body are required."), 400
            message = "Subject and body are required."
            success = "0"
        elif action == "send" and not _newsletter_mail_configured():
            if ajax:
                return jsonify(ok=False, message="SMTP is not configured."), 503
            message = "Newsletter saved as draft, but SMTP is not configured."
            success = "0"
            with get_session() as s:
                s.add(
                    NewsletterIssue(
                        subject=subject,
                        preheader=preheader,
                        greeting_template=greeting_template,
                        body_markdown=body_markdown,
                        body_html=_render_markdown(body_markdown),
                        source_blog_slug=source_blog_slug,
                        status="draft",
                        created_by_admin_id=session.get("admin_user_id"),
                        last_error="SMTP is not configured.",
                    )
                )
        else:
            body_html = _render_markdown(body_markdown)
            plain_text = _newsletter_plain_text(body_markdown)
            with get_session() as s:
                header_template = _get_newsletter_template(s, "header")
                footer_template = _get_newsletter_template(s, "footer")
                header_html = _render_markdown(header_template.body_markdown)
                footer_html = _render_markdown(footer_template.body_markdown)
                footer_text = _newsletter_plain_text(footer_template.body_markdown)
                if action == "send":
                    try:
                        proof = _newsletter_test_serializer().loads(
                            request.form.get("test_token", ""), max_age=86400
                        )
                    except BadData:
                        return jsonify(ok=False, message="Send a test email and approve it before sending to subscribers."), 409
                    if (
                        not isinstance(proof, dict)
                        or proof.get("admin_id") != session.get("admin_user_id")
                        or proof.get("digest") != _newsletter_test_digest(
                            composition, header_template.body_markdown, footer_template.body_markdown
                        )
                        or request.form.get("test_approved") != "1"
                    ):
                        return jsonify(ok=False, message="The newsletter has changed or has not been approved. Send a new test and click Looks good."), 409
                    # Lock the tested draft while claiming delivery, so two
                    # concurrent requests cannot send this draft twice.
                    issue = (
                        s.query(NewsletterIssue)
                        .filter(
                            NewsletterIssue.id == proof.get("issue_id"),
                            NewsletterIssue.created_by_admin_id == session.get("admin_user_id"),
                        )
                        .with_for_update()
                        .one_or_none()
                    )
                    # Existing signed approvals may still point to a draft
                    # created before test emails received their own status.
                    if issue is None or issue.status not in {"draft", "test"}:
                        return jsonify(ok=False, message="This tested draft has already been sent or is no longer available. Check Recent sends."), 409
                    subscribers_query = s.query(NewsletterSubscriber).filter(
                        NewsletterSubscriber.status == "active",
                        NewsletterSubscriber.is_active == True,  # noqa: E712
                    )
                    if selected_recipient_ids:
                        subscribers_query = subscribers_query.filter(
                            NewsletterSubscriber.id.in_(selected_recipient_ids)
                        )
                    else:
                        subscribers_query = subscribers_query.filter(False)
                    subscribers = subscribers_query.order_by(
                        NewsletterSubscriber.created_at.asc()
                    ).all()
                    if not subscribers:
                        return jsonify(ok=False, message="Select at least one active subscriber."), 400
                    if len(subscribers) != request.form.get("recipient_count", type=int):
                        return jsonify(ok=False, message="The active recipient list has changed. Refresh the recipient list before sending."), 409
                    issue.recipient_count = len(subscribers)
                    issue.status = "sending"
                    s.flush()
                    # Persist the claim before contacting SMTP, so a worker
                    # interruption cannot make a partly sent draft reusable.
                    s.commit()

                    sent_count = 0
                    failed_count = 0
                    last_error = None
                    for subscriber in subscribers:
                        try:
                            _send_newsletter_email(
                                recipient_email=subscriber.email,
                                subject=subject,
                                body_html=body_html,
                                body_text=plain_text,
                                unsubscribe_token=subscriber.unsubscribe_token,
                                recipient_name=subscriber.name or "",
                                greeting_template=greeting_template,
                                preheader=preheader,
                                header_html=header_html,
                                footer_html=footer_html,
                                footer_text=footer_text,
                            )
                            sent_count += 1
                        except Exception as exc:
                            failed_count += 1
                            last_error = f"{subscriber.email}: {exc}"

                    issue.sent_count = sent_count
                    issue.failed_count = failed_count
                    issue.last_error = last_error
                    issue.sent_at = datetime.utcnow()
                    issue.status = "sent" if failed_count == 0 else "partial"
                    message = f"Newsletter sent to {sent_count} subscriber(s)."
                    if failed_count:
                        message += f" {failed_count} failed."
                    success = "1" if sent_count else "0"
                else:
                    issue = NewsletterIssue(
                        subject=subject,
                        preheader=preheader,
                        greeting_template=greeting_template,
                        body_markdown=body_markdown,
                        body_html=body_html,
                        source_blog_slug=source_blog_slug,
                        status="draft",
                        created_by_admin_id=session.get("admin_user_id"),
                    )
                    s.add(issue)
                    s.flush()
                    message = "Newsletter draft saved."
                    success = "1"

            if ajax:
                return jsonify(
                    ok=success == "1" and (action != "send" or failed_count == 0),
                    message=message,
                    delivery_finished=action == "send",
                )
            return redirect(
                url_for(
                    "admin.admin_newsletter",
                    tab="compose",
                    message=message,
                    success=success,
                    blog_slug=source_blog_slug or "",
                )
            )

    with get_session() as s:
        subscriber_count = (
            s.query(func.count(NewsletterSubscriber.id))
            .filter(
                NewsletterSubscriber.status == "active",
                NewsletterSubscriber.is_active == True,  # noqa: E712
            )
            .scalar()
            or 0
        )
        status_rows = (
            s.query(NewsletterSubscriber.status, func.count(NewsletterSubscriber.id))
            .group_by(NewsletterSubscriber.status)
            .all()
        )
        status_counts = {status or "unknown": int(count or 0) for status, count in status_rows}
        issues = (
            s.query(NewsletterIssue)
            .filter(NewsletterIssue.status.in_(("sending", "sent", "partial")))
            .order_by(NewsletterIssue.created_at.desc())
            .limit(20)
            .all()
        )
        subscribers = (
            s.query(NewsletterSubscriber)
            .order_by(
                NewsletterSubscriber.status.asc(),
                NewsletterSubscriber.created_at.desc(),
            )
            .all()
        )
        reminder_rows = (
            s.query(NewsletterReminder.subscriber_id, func.count(NewsletterReminder.id), func.max(NewsletterReminder.sent_at))
            .filter(NewsletterReminder.status == "sent")
            .group_by(NewsletterReminder.subscriber_id)
            .all()
        )
        reminder_stats = {
            subscriber_id: {"count": int(count or 0), "last_sent_at": last_sent_at}
            for subscriber_id, count, last_sent_at in reminder_rows
        }
        reminder_history = {}
        for reminder in (
            s.query(NewsletterReminder)
            .order_by(NewsletterReminder.created_at.desc())
            .limit(200)
            .all()
        ):
            reminder_history.setdefault(reminder.subscriber_id, []).append(
                {
                    "status": reminder.status,
                    "subject": reminder.subject,
                    "created_at": reminder.created_at.strftime("%Y-%m-%d %H:%M") if reminder.created_at else "",
                    "sent_at": reminder.sent_at.strftime("%Y-%m-%d %H:%M") if reminder.sent_at else "",
                    "error": reminder.error or "",
                }
            )
        active_subscribers = (
            s.query(NewsletterSubscriber)
            .filter(
                NewsletterSubscriber.status == "active",
                NewsletterSubscriber.is_active == True,  # noqa: E712
            )
            .order_by(NewsletterSubscriber.created_at.asc())
            .all()
        )
        templates = {
            key: _get_newsletter_template(s, key)
            for key in NEWSLETTER_TEMPLATE_DEFAULTS
        }

    reminder_template = templates["reminder"]
    reminder_modal_data = {
        str(subscriber.id): {
            "email": subscriber.email,
            "send_url": url_for("admin.admin_newsletter_subscriber_remind", subscriber_id=subscriber.id),
            "sent_count": reminder_stats.get(subscriber.id, {}).get("count", 0),
            "last_sent_at": (
                reminder_stats.get(subscriber.id, {}).get("last_sent_at").strftime("%Y-%m-%d %H:%M")
                if reminder_stats.get(subscriber.id, {}).get("last_sent_at")
                else "Never"
            ),
            "default_subject": reminder_template.subject,
            "default_body": reminder_template.body_markdown,
            "history": reminder_history.get(subscriber.id, []),
        }
        for subscriber in subscribers
        if subscriber.status == "not_confirmed"
    }

    preview_name = next((sub.name for sub in subscribers if sub.name), "Name")
    test_email, test_name = _get_newsletter_test_recipient()

    return render_template(
        "admin/newsletter.html",
        form=form,
        posts=posts,
        issues=issues,
        subscribers=subscribers,
        reminder_stats=reminder_stats,
        reminder_modal_data=reminder_modal_data,
        active_subscribers=active_subscribers,
        subscriber_count=int(subscriber_count),
        status_counts=status_counts,
        mail_configured=_newsletter_mail_configured(),
        preview_name=preview_name,
        newsletter_test_email=test_email,
        newsletter_test_name=test_name,
        active_tab=active_tab,
        templates=templates,
        template_defaults=NEWSLETTER_TEMPLATE_DEFAULTS,
        stats_preview=_newsletter_stats_placeholders(),
        message=message,
        success=success,
    )


@bp.post("/admin/newsletter/subscribers/<int:subscriber_id>/remind")
def admin_newsletter_subscriber_remind(subscriber_id: int):
    custom_subject = (request.form.get("subject") or "").strip()
    custom_body = (request.form.get("body_markdown") or "").strip()
    with get_session() as s:
        subscriber = s.get(NewsletterSubscriber, subscriber_id)
        if subscriber is None:
            abort(404)
        if subscriber.status != "not_confirmed" or subscriber.is_active:
            return redirect(url_for("admin.admin_newsletter", tab="subscribers", message="Only unconfirmed subscribers can be reminded.", success=0))
        if not subscriber.confirm_token:
            subscriber.confirm_token = uuid.uuid4().hex

        reminder_template = _get_newsletter_template(s, "reminder")
        header_template = _get_newsletter_template(s, "header")
        footer_template = _get_newsletter_template(s, "footer")
        subject = custom_subject or reminder_template.subject
        body_markdown = custom_body or reminder_template.body_markdown
        if "{{ confirm_url }}" not in body_markdown:
            return redirect(url_for("admin.admin_newsletter", tab="subscribers", message="The reminder must include {{ confirm_url }}.", success=0))
        name = subscriber.name or ""
        stats = _newsletter_stats_placeholders()
        subject = _render_newsletter_template_text(subject, name=name, extra=stats)
        body_markdown = _render_newsletter_template_text(body_markdown, name=name, extra=stats)
        header_markdown = _render_newsletter_template_text(header_template.body_markdown, name=name)
        footer_markdown = _render_newsletter_template_text(footer_template.body_markdown, name=name)
        log = NewsletterReminder(subscriber_id=subscriber.id, subject=subject[:255], body_markdown=body_markdown, status="sending", created_by_admin_id=session.get("admin_user_id"))
        s.add(log)
        s.flush()
        try:
            _send_confirmation_email(
                recipient_email=subscriber.email, recipient_name=name,
                confirm_token=subscriber.confirm_token, unsubscribe_token=subscriber.unsubscribe_token,
                subject=subject, body_html=_render_markdown(body_markdown),
                body_text=_newsletter_plain_text(body_markdown),
                header_html=_render_markdown(header_markdown), footer_html=_render_markdown(footer_markdown),
                footer_text=_newsletter_plain_text(footer_markdown),
            )
            log.status, log.sent_at = "sent", datetime.utcnow()
            message, success = f"Confirmation reminder sent to {subscriber.email}.", 1
        except Exception as exc:
            log.status, log.error = "failed", str(exc)
            current_app.logger.exception("newsletter_reminder_send_failed")
            message, success = f"Could not send reminder to {subscriber.email}: {exc}", 0
    return redirect(url_for("admin.admin_newsletter", tab="subscribers", message=message, success=success))


@bp.post("/admin/newsletter/templates")
def admin_newsletter_templates_update():
    confirm_body = (request.form.get("confirm_body_markdown") or "").strip()
    reminder_body = (request.form.get("reminder_body_markdown") or "").strip()
    if "{{ confirm_url }}" not in confirm_body or "{{ confirm_url }}" not in reminder_body:
        return redirect(
            url_for(
                "admin.admin_newsletter",
                tab="templates",
                message="Confirmation and reminder emails must include {{ confirm_url }}.",
                success=0,
            )
        )

    updated = 0
    with get_session() as s:
        for key in NEWSLETTER_TEMPLATE_DEFAULTS:
            default_subject = NEWSLETTER_TEMPLATE_DEFAULTS[key]["subject"]
            subject = (request.form.get(f"{key}_subject") or default_subject).strip()
            body_markdown = (request.form.get(f"{key}_body_markdown") or "").strip()
            if not subject or (key != "header" and not body_markdown):
                continue
            template = _get_newsletter_template(s, key)
            template.subject = subject[:255]
            template.body_markdown = body_markdown
            updated += 1

    return redirect(
        url_for(
            "admin.admin_newsletter",
            tab="templates",
            message=f"Updated {updated} email template(s).",
            success=1 if updated else 0,
        )
    )


@bp.post("/admin/newsletter/templates/<key>/reset")
def admin_newsletter_templates_reset(key: str):
    defaults = NEWSLETTER_TEMPLATE_DEFAULTS.get(key)
    if defaults is None:
        abort(404)

    with get_session() as s:
        template = _get_newsletter_template(s, key)
        template.subject = defaults["subject"]
        template.body_markdown = defaults["body_markdown"]

    return redirect(
        url_for(
            "admin.admin_newsletter",
            tab="templates",
            message=f"{defaults['label']} reset to the default text.",
            success=1,
        )
    )


@bp.get("/admin/upload-mails")
def admin_upload_mails():
    message = (request.args.get("message") or "").strip()
    success = (request.args.get("success") or "").strip()
    upload_template_keys = ("upload_received", "upload_accepted")
    with get_session() as s:
        logs = (
            s.query(UploadMailLog)
            .order_by(UploadMailLog.created_at.desc())
            .limit(200)
            .all()
        )
        templates = {
            key: _get_newsletter_template(s, key)
            for key in upload_template_keys
        }
        status_rows = (
            s.query(UploadMailLog.status, func.count(UploadMailLog.id))
            .group_by(UploadMailLog.status)
            .all()
        )
    status_counts = {status or "unknown": int(count or 0) for status, count in status_rows}
    rows = [
        {
            "id": log.id,
            "event": log.event,
            "recipient_email": log.recipient_email,
            "recipient_name": log.recipient_name or "",
            "subject": log.subject,
            "file_count": log.file_count,
            "file_names": _decode_upload_mail_file_names(log.file_names),
            "status": log.status,
            "reason": log.reason,
            "error": log.error,
            "created_at": log.created_at,
            "sent_at": log.sent_at,
            "created_by_admin_id": log.created_by_admin_id,
        }
        for log in logs
    ]
    return render_template(
        "admin/upload_mails.html",
        rows=rows,
        templates=templates,
        template_defaults={
            key: NEWSLETTER_TEMPLATE_DEFAULTS[key]
            for key in upload_template_keys
        },
        status_counts=status_counts,
        mail_configured=_newsletter_mail_configured(),
        message=message,
        success=success,
    )


@bp.post("/admin/upload-mails/templates")
def admin_upload_mail_templates_update():
    updated = 0
    with get_session() as s:
        for key in ("upload_received", "upload_accepted"):
            default_subject = NEWSLETTER_TEMPLATE_DEFAULTS[key]["subject"]
            subject = (request.form.get(f"{key}_subject") or default_subject).strip()
            body_markdown = (request.form.get(f"{key}_body_markdown") or "").strip()
            if not subject or not body_markdown:
                continue
            template = _get_newsletter_template(s, key)
            template.subject = subject[:255]
            template.body_markdown = body_markdown
            updated += 1

    return redirect(
        url_for(
            "admin.admin_upload_mails",
            message=f"Updated {updated} upload email template(s).",
            success=1 if updated else 0,
        )
    )


@bp.post("/admin/newsletter/subscribers/<int:subscriber_id>/update")
def admin_newsletter_subscriber_update(subscriber_id: int):
    allowed_statuses = {"active", "not_confirmed", "unsubscribed"}
    status = (request.form.get("status") or "").strip()
    name = re.sub(r"\s+", " ", (request.form.get("name") or "").strip())[:120]

    if status not in allowed_statuses:
        return redirect(
            url_for(
                "admin.admin_newsletter",
                tab="subscribers",
                message="Invalid subscriber status.",
                success=0,
            )
        )

    updated = False
    with get_session() as s:
        subscriber = (
            s.query(NewsletterSubscriber)
            .filter(NewsletterSubscriber.id == subscriber_id)
            .one_or_none()
        )
        if subscriber is not None:
            updated = True
            subscriber.name = name or None
            subscriber.status = status
            if status == "active":
                subscriber.is_active = True
                subscriber.confirmed_at = subscriber.confirmed_at or datetime.utcnow()
                subscriber.unsubscribed_at = None
            elif status == "not_confirmed":
                subscriber.is_active = False
                subscriber.confirmed_at = None
                subscriber.unsubscribed_at = None
                subscriber.confirm_token = subscriber.confirm_token or uuid.uuid4().hex
            elif status == "unsubscribed":
                subscriber.is_active = False
                subscriber.unsubscribed_at = subscriber.unsubscribed_at or datetime.utcnow()

    return redirect(
        url_for(
            "admin.admin_newsletter",
            tab="subscribers",
            message="Subscriber updated." if updated else "Subscriber not found.",
            success=1 if updated else 0,
        )
    )


@bp.post("/admin/newsletter/subscribers/<int:subscriber_id>/delete")
def admin_newsletter_subscriber_delete(subscriber_id: int):
    deleted = False
    with get_session() as s:
        subscriber = (
            s.query(NewsletterSubscriber)
            .filter(NewsletterSubscriber.id == subscriber_id)
            .one_or_none()
        )
        if subscriber is not None:
            deleted = True
            s.query(NewsletterReminder).filter(
                NewsletterReminder.subscriber_id == subscriber.id
            ).delete(synchronize_session=False)
            s.delete(subscriber)

    return redirect(
        url_for(
            "admin.admin_newsletter",
            tab="subscribers",
            message="Subscriber deleted." if deleted else "Subscriber not found.",
            success=1 if deleted else 0,
        )
    )


@bp.post("/admin/newsletter/sends/<int:issue_id>/delete")
def admin_newsletter_issue_delete(issue_id: int):
    deleted = False
    with get_session() as s:
        issue = (
            s.query(NewsletterIssue)
            .filter(NewsletterIssue.id == issue_id)
            .one_or_none()
        )
        if issue is not None:
            deleted = True
            s.delete(issue)

    return redirect(
        url_for(
            "admin.admin_newsletter",
            tab="sends",
            message="Send removed from history." if deleted else "Send not found.",
            success=1 if deleted else 0,
        )
    )


@bp.route("/admin/deleted")
def admin_deleted():
    show_all = request.args.get("all") in {"1", "true", "True"}
    deleted_limit = _admin_list_limit("ADMIN_DELETED_LIMIT")

    with get_session() as s:
        base_query = s.query(PBFile.id).filter(PBFile.is_current == False)  # noqa: E712
        total_count = base_query.count()
        query = (
            s.query(
                PBFile.file_name,
                PBFile.path,
                PBFile.country,
                PBFile.unit,
                PBFile.instance,
                PBFile.subunit,
                PBFile.year,
                PBFile.file_mtime,
                PBFile.ingested_at,
                PBFile.webpage_name,
                PBFile.vote_type,
                PBFile.supersedes_id,
                PBFile.id,
            )
            .filter(PBFile.is_current == False)  # noqa: E712
            .order_by(PBFile.ingested_at.desc())
        )
        if not show_all:
            query = query.limit(deleted_limit)
        rows = query.all()

        # Convert to plain dicts so templates don't rely on active DB session
        files: List[Dict[str, Any]] = [
            {
                "file_name": r.file_name,
                "path": r.path,
                "country": r.country,
                "unit": r.unit,
                "instance": r.instance,
                "subunit": r.subunit,
                "year": r.year,
                "file_mtime": r.file_mtime,
                "ingested_at": r.ingested_at,
                "webpage_name": r.webpage_name,
                "vote_type": r.vote_type,
                "supersedes_id": r.supersedes_id,
                "id": r.id,
                "deleted_at": _extract_deletion_timestamp(r.path),
                "file_exists": Path(r.path).exists() if r.path else False,
            }
            for r in rows
        ]

    # Optional banner message
    msg = request.args.get("message")
    succ = request.args.get("success")
    success: Optional[bool] = None
    if succ is not None:
        success = succ in {"1", "true", "True"}

    return render_template(
        "admin/admin_deleted.html",
        files=files,
        count=total_count,
        showing_count=len(files),
        deleted_limit=deleted_limit,
        show_all_files=show_all,
        message=msg,
        success=success,
    )


@bp.route("/admin/comments")
def admin_comments():
    # Optional filter: only active comments
    active_only = request.args.get("active") in {"1", "true", "True"}
    rows = _get_comment_usages(include_inactive=not active_only)
    total = len(rows)
    active_count = (
        sum(1 for r in rows if r.get("is_active")) if not active_only else total
    )
    inactive_count = total - active_count if not active_only else 0

    return render_template(
        "admin/comments.html",
        rows=rows,
        total=total,
        active_only=active_only,
        active_count=active_count,
        inactive_count=inactive_count,
    )


def _tmp_upload_dir() -> Path:
    return admin_waiting_room_dir()


def _tmp_validation_cache_path(name: str) -> Path:
    return _tmp_upload_dir() / f".{name}.validation.json"


def _tmp_public_marker_path(name: str) -> Path:
    return _tmp_upload_dir() / f".{name}.public.json"


def _is_visible_tmp_pb(path: Path, tmp_dir: Path) -> bool:
    """Return true only for complete waiting-room datasets.

    Uploaders should write into hidden/non-.pb staging names and atomically
    rename to the final .pb name only after the full payload is present.
    """
    name = path.name
    if (
        name.startswith(".")
        or name.startswith("temp_")
        or not name.endswith(".pb")
        or not is_safe_regular_file(path, tmp_dir)
    ):
        return False
    return True


def _iter_tmp_pb_files(tmp_dir: Path | None = None) -> list[Path]:
    tmp_dir = tmp_dir or _tmp_upload_dir()
    return [
        p for p in sorted(tmp_dir.glob("*.pb")) if _is_visible_tmp_pb(p, tmp_dir)
    ]


def _canonical_name_from_tile(tile: dict, fallback_name: str) -> str:
    webpage_name = (tile.get("webpage_name") or "").strip()
    return normalize_storage_filename(
        f"{webpage_name}.pb" if webpage_name else fallback_name,
        fallback_stem=Path(fallback_name).stem or "file",
    )


def _move_tmp_sidecar(old_name: str, new_name: str, suffix: str) -> None:
    old_path = _tmp_upload_dir() / f".{old_name}.{suffix}"
    new_path = _tmp_upload_dir() / f".{new_name}.{suffix}"
    try:
        if old_path.exists() and not new_path.exists():
            old_path.replace(new_path)
    except Exception:
        current_app.logger.warning(
            "Could not rename waiting-room sidecar %s to %s",
            old_path,
            new_path,
        )


def _canonicalize_tmp_pb_file(path: Path, tile: dict, tmp_dir: Path) -> Path:
    canonical_name = _canonical_name_from_tile(tile, path.name)
    if not canonical_name or canonical_name == path.name:
        return path

    target = tmp_dir / canonical_name
    if target.exists() or target.is_symlink():
        return path

    path.replace(target)
    _move_tmp_sidecar(path.name, canonical_name, "validation.json")
    _move_tmp_sidecar(path.name, canonical_name, "public.json")
    tile["file_name"] = canonical_name
    tile["path"] = str(target)
    return target


def _load_tmp_validation_cache(file_path: Path) -> Optional[Dict[str, Any]]:
    validation_cache_path = _tmp_validation_cache_path(file_path.name)
    try:
        if (
            validation_cache_path.exists()
            and validation_cache_path.stat().st_mtime >= file_path.stat().st_mtime
        ):
            with open(validation_cache_path, "r") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else None
    except Exception:
        return None
    return None


def _extract_deletion_timestamp(file_path: str) -> Optional[datetime]:
    """Extract deletion timestamp from archived file path"""
    if not file_path:
        return None

    # Look for timestamp patterns in the path like: 20241015T143022Z or replaced_20241015T143022Z
    timestamp_pattern = r"(?:replaced_)?(\d{8}T\d{6}Z)"
    match = re.search(timestamp_pattern, file_path)

    if match:
        timestamp_str = match.group(1)
        try:
            # Parse the timestamp: YYYYMMDDTHHMMSSZ
            return datetime.strptime(timestamp_str, "%Y%m%dT%H%M%SZ")
        except ValueError:
            pass

    return None


def _create_replacement_record(
    s,
    existing_rec: PBFile,
    *,
    file_name: str,
    target: Path,
    tile: dict,
    archived_to: Optional[Path],
    validation: Optional[Dict[str, Any]] = None,
) -> PBFile:
    stat = target.stat()
    file_mtime = datetime.utcfromtimestamp(stat.st_mtime)
    now = datetime.utcnow()
    first_ingested_at = existing_rec.first_ingested_at or existing_rec.ingested_at or now
    group_key = _build_group_key(
        tile.get("country") or "",
        tile.get("unit") or "",
        tile.get("instance") or "",
        tile.get("subunit") or "",
    )

    existing_rec.is_current = False
    if archived_to:
        existing_rec.path = str(archived_to)

    rec = PBFile(
        file_name=file_name,
        path=str(target),
        country=tile.get("country"),
        unit=tile.get("unit"),
        instance=tile.get("instance"),
        subunit=tile.get("subunit"),
        webpage_name=tile.get("webpage_name"),
        year=tile.get("year_raw"),
        description=tile.get("description"),
        currency=tile.get("currency"),
        num_votes=int(tile.get("num_votes_raw") or 0),
        num_projects=int(tile.get("num_projects_raw") or 0),
        num_selected_projects=(
            int(tile.get("num_selected_projects_raw"))
            if tile.get("num_selected_projects_raw") is not None
            else None
        ),
        budget=tile.get("budget_raw"),
        vote_type=tile.get("vote_type"),
        vote_length=tile.get("vote_length_raw"),
        fully_funded=bool(tile.get("fully_funded") or False),
        experimental=bool(tile.get("experimental") or False),
        rule_raw=tile.get("rule_raw"),
        edition=tile.get("edition"),
        language=tile.get("language"),
        quality=float(tile.get("quality") or 0.0),
        has_geo=bool(tile.get("has_geo") or False),
        has_category=bool(tile.get("has_category") or False),
        has_beneficiaries=bool(tile.get("has_beneficiaries") or False),
        min_length=tile.get("min_length"),
        max_length=tile.get("max_length"),
        min_sum_points=tile.get("min_sum_points"),
        max_sum_points=tile.get("max_sum_points"),
        max_sum_cost=tile.get("max_sum_cost"),
        max_sum_cost_per_category=tile.get("max_sum_cost_per_category"),
        max_total_cost=tile.get("max_total_cost"),
        file_mtime=file_mtime,
        ingested_at=now,
        first_ingested_at=first_ingested_at,
        is_first_addition=False,
        is_current=True,
        supersedes_id=existing_rec.id,
        group_key=group_key or "",
        search_text_norm=pb_service.build_pbfile_search_text_norm(
            file_name,
            tile.get("webpage_name"),
            tile.get("description"),
            tile.get("country"),
            tile.get("unit"),
            tile.get("instance"),
            tile.get("subunit"),
        ),
    )
    s.add(rec)
    s.flush()

    if validation is not None:
        issue_counts = count_issues(validation)
        _upsert_db_validation_cache(
            s,
            rec,
            validation,
            _checker_status_from_validation(validation),
            issue_counts["errors"],
            issue_counts["warnings"],
        )

    try:
        for idx_c, text in enumerate(tile.get("comments") or [], start=1):
            if text:
                s.add(PBComment(file_id=rec.id, idx=idx_c, text=str(text), is_active=True))
    except Exception:
        pass

    try:
        cat_counts = tile.get("categories_counts") or {}
        cat_disp = tile.get("categories_display") or {}
        for norm, cnt in cat_counts.items():
            norm_str = str(norm).strip().lower()
            if not norm_str:
                continue
            s.add(
                PBCategory(
                    file_id=rec.id,
                    value=str(cat_disp.get(norm_str, norm_str)),
                    norm=norm_str,
                    count_in_file=int(cnt or 1),
                    is_active=True,
                )
            )

        beneficiaries_counts = tile.get("beneficiaries_counts") or {}
        beneficiaries_display = tile.get("beneficiaries_display") or {}
        for norm, cnt in beneficiaries_counts.items():
            norm_str = str(norm).strip().lower()
            if not norm_str:
                continue
            s.add(
                PBBeneficiary(
                    file_id=rec.id,
                    value=str(beneficiaries_display.get(norm_str, norm_str)),
                    norm=norm_str,
                    count_in_file=int(cnt or 1),
                    is_active=True,
                )
            )
    except Exception:
        pass

    try:
        s.query(PBComment).filter(PBComment.file_id == existing_rec.id).update(
            {PBComment.is_active: False}, synchronize_session=False
        )
        s.query(PBCategory).filter(PBCategory.file_id == existing_rec.id).update(
            {PBCategory.is_active: False}, synchronize_session=False
        )
        s.query(PBBeneficiary).filter(PBBeneficiary.file_id == existing_rec.id).update(
            {PBBeneficiary.is_active: False}, synchronize_session=False
        )
    except Exception:
        pass

    return rec


def _list_tmp_tiles() -> list[dict]:
    tmp_dir = _tmp_upload_dir()
    tiles: list[dict] = []
    for p in _iter_tmp_pb_files(tmp_dir):
        try:
            t = _parse_pb_to_tile(p)
            p = _canonicalize_tmp_pb_file(p, t, tmp_dir)
            tile_data = _format_preview_tile(t)
            # Add upload date
            tile_data["upload_date"] = datetime.fromtimestamp(p.stat().st_mtime).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            # Public submission marker
            try:
                import json

                marker_path = _tmp_public_marker_path(p.name)
                if marker_path.exists():
                    with open(marker_path, "r") as mf:
                        marker = json.load(mf) or {}
                    tile_data["public_submission"] = bool(
                        marker.get("public_submission")
                    )
                    tile_data["submitted_email"] = marker.get("email") or ""
                    tile_data["submitted_name"] = marker.get("name") or ""
                else:
                    tile_data["public_submission"] = False
                    tile_data["submitted_email"] = ""
                    tile_data["submitted_name"] = ""
            except Exception:
                tile_data["public_submission"] = False
                tile_data["submitted_email"] = ""
                tile_data["submitted_name"] = ""

            # Add validation - check for cached validation first
            validation_cache_path = _tmp_validation_cache_path(p.name)
            validation = _load_tmp_validation_cache(p)

            # If no cached validation, validate and cache it
            if validation is None:
                validation = validate_pb_file(p)
                # Cache the validation result
                try:
                    import json

                    with open(validation_cache_path, "w") as f:
                        json.dump(validation, f)
                except Exception:
                    pass  # If cache write fails, continue without caching

            tile_data["validation"] = validation
            tile_data["validation_summary"] = format_validation_summary(validation)
            issue_counts = count_issues(validation)
            tile_data["error_count"] = issue_counts["errors"]
            tile_data["warning_count"] = issue_counts["warnings"]

            tiles.append(tile_data)
        except Exception as e:
            # Skip unreadable files, but still show a minimal entry
            tiles.append(
                {
                    "file_name": p.name,
                    "title": p.stem.replace("_", " "),
                    "description": "(Failed to parse)",
                    "num_votes": "—",
                    "num_projects": "—",
                    "budget": "—",
                    "vote_type": "",
                    "vote_length": "—",
                    "validation": {
                        "valid": False,
                        "errors": None,
                        "warnings": None,
                        "error_message": f"Parse error: {e.__class__.__name__}: {str(e)}. This file cannot be checked and is likely corrupted or malformed.",
                    },
                    "validation_summary": f"⚠ Parse error: {e.__class__.__name__}: {str(e)}. File likely corrupted.",
                    "error_count": 0,
                    "warning_count": 0,
                }
            )
    return tiles


def _format_preview_tile(tile: dict) -> dict:
    # Convert parse_pb_to_tile output to the public tile shape used on main page
    budget = tile.get("budget_raw")
    currency = tile.get("currency") or ""
    return {
        "file_name": tile.get("file_name", ""),
        "title": tile.get("title")
        or tile.get("webpage_name")
        or tile.get("file_name", "").replace("_", " "),
        "webpage_name": tile.get("webpage_name") or "",
        "description": tile.get("description") or "",
        "currency": currency,
        "num_votes": _format_int(int(tile.get("num_votes_raw") or 0)),
        "num_votes_raw": int(tile.get("num_votes_raw") or 0),
        "num_projects": _format_int(int(tile.get("num_projects_raw") or 0)),
        "num_projects_raw": int(tile.get("num_projects_raw") or 0),
        "num_selected_projects": (
            _format_int(int(tile.get("num_selected_projects_raw")))
            if tile.get("num_selected_projects_raw") is not None
            else "—"
        ),
        "num_selected_projects_raw": (
            int(tile.get("num_selected_projects_raw"))
            if tile.get("num_selected_projects_raw") is not None
            else None
        ),
        "budget": (
            _format_budget(currency, float(budget) if budget is not None else 0)
            if budget is not None
            else "—"
        ),
        "budget_raw": budget,
        "vote_type": tile.get("vote_type") or "",
        "vote_length": _format_vote_length(tile.get("vote_length_raw")),
        "vote_length_raw": tile.get("vote_length_raw"),
        "country": tile.get("country") or "",
        "unit": tile.get("unit") or "",
        "city": tile.get("unit") or "",
        "instance": tile.get("instance") or "",
        "subunit": tile.get("subunit") or "",
        "year": str(tile.get("year_raw")) if tile.get("year_raw") is not None else "",
        "year_raw": tile.get("year_raw"),
        "fully_funded": bool(tile.get("fully_funded") or False),
        "experimental": bool(tile.get("experimental") or False),
        "quality": float(tile.get("quality") or 0.0),
        "rule_raw": tile.get("rule_raw") or "",
        "edition": tile.get("edition") or "",
        "language": tile.get("language") or "",
        "comments": tile.get("comments") or [],
    }


def _unique_tile_comments(tiles: List[dict]) -> List[str]:
    unique_comments = []
    seen_comments = set()
    for tile in tiles:
        for comment in tile.get("comments") or []:
            comment = comment.strip()
            if comment and comment not in seen_comments:
                seen_comments.add(comment)
                unique_comments.append(comment)
    return unique_comments


def _render_upload_tiles(*, preview_name: str | None = None):
    tiles = _list_tmp_tiles()
    unique_comments = _unique_tile_comments(tiles)
    initial_preview = None
    if preview_name is not None:
        initial_preview = next(
            (t for t in tiles if t.get("file_name") == preview_name), None
        )
        if initial_preview is None:
            abort(404)

    settings = _load_upload_settings()
    checker_version = None
    try:
        checker_version = get_checker_version()
    except Exception:
        checker_version = None
    # Precompute existence/conflict flags for each tile to adjust UI
    try:
        with get_session() as s:
            webpage_names = [
                (t.get("webpage_name") or "").strip()
                for t in tiles
                if (t.get("webpage_name") or "").strip()
            ]
            existing_webpage_names = set()
            if webpage_names:
                existing_webpage_names = {
                    str(name)
                    for (name,) in (
                        s.query(PBFile.webpage_name)
                        .filter(
                            PBFile.webpage_name.in_(webpage_names),
                            PBFile.is_current == True,  # noqa: E712
                        )
                        .all()
                    )
                    if name
                }
            for t in tiles:
                webpage_name = (t.get("webpage_name") or "").strip()
                webpage_conflict = webpage_name in existing_webpage_names
                # Overwrite determination is based only on webpage_name
                t["exists_conflict"] = bool(webpage_conflict)
                t["name_conflict"] = False
                t["webpage_conflict"] = bool(webpage_conflict)
                t["group_conflict"] = False
    except Exception:
        # If any error, don't block rendering; flags will be absent/false
        pass
    # Support message via query params after redirects
    msg = request.args.get("message")
    succ = request.args.get("success")
    success: Optional[bool] = None
    if succ is not None:
        success = succ in {"1", "true", "True"}
    return render_template(
        "admin/upload_tiles.html",
        message=msg,
        success=success,
        tiles=tiles,
        count=len(tiles),
        unique_comments=unique_comments,
        upload_settings=settings,
        checker_version=checker_version,
        initial_preview=(
            {
                "file": initial_preview.get("file_name", ""),
                "title": initial_preview.get("title", ""),
            }
            if initial_preview
            else None
        ),
    )


@bp.get("/admin/upload")
def upload_tiles():
    return _render_upload_tiles()


@bp.get("/admin/upload/preview/<path:name>")
def upload_tiles_preview(name: str):
    """Open a waiting-room file preview at an admin-shareable URL."""
    if not name or "/" in name or ".." in name or not name.endswith(".pb"):
        abort(404)
    return _render_upload_tiles(preview_name=name)


@bp.post("/admin/upload")
@limiter.limit("15/minute; 300/day")
def upload_tiles_post():
    if "files" not in request.files:
        tiles = _list_tmp_tiles()
        checker_version = None
        try:
            checker_version = get_checker_version()
        except Exception:
            checker_version = None
        return render_template(
            "admin/upload_tiles.html",
            message="No files part in request.",
            success=False,
            tiles=tiles,
            count=len(tiles),
            unique_comments=_unique_tile_comments(tiles),
            checker_version=checker_version,
        )
    files = request.files.getlist("files")
    if not files:
        tiles = _list_tmp_tiles()
        checker_version = None
        try:
            checker_version = get_checker_version()
        except Exception:
            checker_version = None
        return render_template(
            "admin/upload_tiles.html",
            message="Please choose at least one .pb file.",
            success=False,
            tiles=tiles,
            count=len(tiles),
            unique_comments=_unique_tile_comments(tiles),
            checker_version=checker_version,
        )

    # Check if user confirmed to force replace duplicates
    force_replace = request.form.get("force_replace") in {"1", "true", "True"}

    tmp_dir = _tmp_upload_dir()
    settings = _load_upload_settings()
    max_bytes_per_file = int(settings.get("max_file_mb", 10)) * 1024 * 1024
    saved = 0
    results = []
    overwrites_rejected = (
        []
    )  # webpage_names rejected due to duplicates (when not force_replace)
    overwrites_replaced = []  # webpage_names that were replaced (when force_replace)

    # Build a map of existing temp files by webpage_name for duplicate checking
    existing_temp_files = {}  # webpage_name -> filename
    for existing_file in _iter_tmp_pb_files(tmp_dir):
        try:
            tile_data = _parse_pb_to_tile(existing_file)
            existing_file = _canonicalize_tmp_pb_file(
                existing_file,
                tile_data,
                tmp_dir,
            )
            existing_webpage_name = (tile_data.get("webpage_name") or "").strip()
            if existing_webpage_name:
                existing_temp_files[existing_webpage_name] = existing_file.name
        except Exception:
            # Skip files that can't be parsed
            pass

    # --- Pass 1: save each upload to a private scratch path, run security checks,
    # and parse its META so we know the webpage_name it would resolve to. Nothing
    # is written under its final/canonical name yet, so an intra-batch collision
    # (detected in pass 2) can be rejected atomically before any waiting-room
    # file is created or treated as a new dataset version.
    pending: List[Dict[str, Any]] = []
    for f in files:
        fname = normalize_storage_filename(f.filename or "").strip()
        if not fname:
            results.append(
                {
                    "ok": False,
                    "name": "(unnamed)",
                    "msg": "Empty filename.",
                    "validation": None,
                }
            )
            continue
        if not fname.endswith(".pb"):
            results.append(
                {
                    "ok": False,
                    "name": fname,
                    "msg": "Only .pb files are allowed.",
                    "validation": None,
                }
            )
            continue
        temp_save_path: Path | None = None
        try:
            # Save to a temporary location first to parse and get webpage_name
            temp_save_path = tmp_dir / f".incoming_{uuid.uuid4().hex}.tmp"
            f.save(str(temp_save_path))

            file_ok, file_error = inspect_uploaded_file(temp_save_path)
            if not file_ok:
                temp_save_path.unlink(missing_ok=True)
                results.append(
                    {
                        "ok": False,
                        "name": fname,
                        "msg": file_error,
                        "validation": None,
                    }
                )
                log_security_event(
                    current_app.logger,
                    "admin_upload_rejected",
                    name=fname,
                    reason=file_error,
                    admin_user_id=session.get("admin_user_id"),
                    remote_addr=get_remote_address(),
                )
                continue

            formula_hits = detect_formula_injection_cells(temp_save_path)
            if formula_hits:
                temp_save_path.unlink(missing_ok=True)
                results.append(
                    {
                        "ok": False,
                        "name": fname,
                        "msg": "Potential spreadsheet formula content detected at " + ", ".join(formula_hits),
                        "validation": None,
                    }
                )
                log_security_event(
                    current_app.logger,
                    "admin_upload_rejected",
                    name=fname,
                    reason="formula_injection",
                    hits=formula_hits,
                    admin_user_id=session.get("admin_user_id"),
                    remote_addr=get_remote_address(),
                )
                continue

            # Enforce max size per file (dynamic)
            try:
                size = temp_save_path.stat().st_size
                if size > max_bytes_per_file:
                    temp_save_path.unlink(missing_ok=True)
                    results.append(
                        {
                            "ok": False,
                            "name": fname,
                            "msg": f"File too large. Maximum allowed size is {int(settings.get('max_file_mb', 10))} MB.",
                            "validation": None,
                        }
                    )
                    continue
            except Exception:
                # If size check fails, continue; parse step may still fail later
                pass

            # Parse the uploaded file to get its webpage_name
            try:
                uploaded_tile = _parse_pb_to_tile(temp_save_path)
            except Exception as parse_err:
                # If parsing fails, we can't check webpage_name, so reject the file
                temp_save_path.unlink(missing_ok=True)
                results.append(
                    {
                        "ok": False,
                        "name": fname,
                        "msg": f"Failed to parse file: {parse_err}",
                        "validation": None,
                    }
                )
                continue

            target_fname = _canonical_name_from_tile(uploaded_tile, fname)

            target = tmp_dir / target_fname
            if target.exists() and target.is_symlink():
                temp_save_path.unlink(missing_ok=True)
                results.append(
                    {
                        "ok": False,
                        "name": fname,
                        "msg": "Unsafe target path.",
                        "validation": None,
                    }
                )
                continue

            info = BatchFileWebpageInfo.from_tile(fname, uploaded_tile)
            pending.append(
                {
                    "fname": fname,
                    "temp_save_path": temp_save_path,
                    "target_fname": target_fname,
                    "target": target,
                    "info": info,
                }
            )
        except Exception as e:
            # Clean up temp file if it still exists
            if temp_save_path is not None:
                try:
                    temp_save_path.unlink(missing_ok=True)
                except Exception:
                    pass
            results.append(
                {
                    "ok": False,
                    "name": fname,
                    "msg": f"Failed to save: {e.__class__.__name__}: {e}",
                    "validation": None,
                }
            )

    # --- Pass 2: reject the WHOLE batch atomically if any two files in it would
    # resolve to the same webpage_name (comparing stripped + casefolded values).
    # No file from this batch is saved to the waiting room in that case, and none
    # of them is treated as a new/overwriting version of an existing dataset.
    collisions = _find_webpage_name_collisions(item["info"] for item in pending)
    if collisions:
        for item in pending:
            try:
                item["temp_save_path"].unlink(missing_ok=True)
            except Exception:
                pass
            results.append(
                {
                    "ok": False,
                    "name": item["fname"],
                    "webpage_name": item["info"].webpage_name,
                    "msg": "Upload rejected: this file's webpage_name collides with "
                    "another file in the same batch. No files from this batch were saved.",
                    "validation": None,
                }
            )
        log_security_event(
            current_app.logger,
            "admin_upload_batch_rejected",
            reason="webpage_name_collision",
            collisions=_collisions_to_payload(collisions),
            admin_user_id=session.get("admin_user_id"),
            remote_addr=get_remote_address(),
        )
        tiles = _list_tmp_tiles()
        error_message = _format_webpage_name_collision_message(collisions)
        if request.headers.get("X-Requested-With") == "fetch" or request.is_json:
            return jsonify(
                {
                    "ok": False,
                    "batch_rejected": True,
                    "message": error_message,
                    "error": error_message,
                    "collisions": _collisions_to_payload(collisions),
                    "results": results,
                    "processed": len(files),
                    "saved": 0,
                    "overwrites_rejected": [],
                    "overwrites_replaced": [],
                    "tiles_count": len(tiles),
                }
            )
        return render_template(
            "admin/upload_tiles.html",
            message=error_message,
            success=False,
            results=results,
            tiles=tiles,
            count=len(tiles),
            unique_comments=_unique_tile_comments(tiles),
            checker_version=get_checker_version(),
        )

    # --- Pass 3: no intra-batch collision; proceed with the existing single-file
    # de-duplication against files already present in the waiting room (unrelated
    # to this batch), moving each scratch file to its final canonical name.
    for item in pending:
        fname = item["fname"]
        temp_save_path = item["temp_save_path"]
        target_fname = item["target_fname"]
        target = item["target"]
        uploaded_webpage_name = item["info"].webpage_name
        try:
            # Check if a file with the same webpage_name already exists in temp
            existing_filename = None
            if uploaded_webpage_name and uploaded_webpage_name in existing_temp_files:
                existing_filename = existing_temp_files[uploaded_webpage_name]

                if not force_replace:
                    # Reject - ask user for confirmation to replace (single file only)
                    temp_save_path.unlink(missing_ok=True)
                    overwrites_rejected.append(uploaded_webpage_name)
                    results.append(
                        {
                            "ok": False,
                            "name": fname,
                            "msg": f"⚠ A file with this dataset already exists in temp ({existing_filename}).",
                            "validation": None,
                        }
                    )
                    continue
                else:
                    # force_replace=True: remove old file and track as replaced
                    old_file_path = tmp_dir / existing_filename
                    old_file_path.unlink(missing_ok=True)
                    _tmp_validation_cache_path(existing_filename).unlink(missing_ok=True)
                    _tmp_public_marker_path(existing_filename).unlink(missing_ok=True)
                    overwrites_replaced.append(uploaded_webpage_name)

            # Move temp file to final location
            temp_save_path.rename(target)

            # Don't validate inline - let the frontend trigger validation with progress
            saved += 1
            upload_msg = "Uploaded to /tmp."
            if existing_filename:
                upload_msg += f" (Replaced existing file: {existing_filename})"
            # Inform user if file was renamed based on META data
            if target_fname != fname:
                upload_msg += f" (Saved as {target_fname})"
            results.append(
                {
                    "ok": True,
                    "name": target_fname,  # Report the actual saved filename
                    "original_name": fname,  # Keep track of original for reference
                    "msg": upload_msg,
                    "needs_validation": True,
                }
            )
            log_security_event(
                current_app.logger,
                "admin_upload_saved",
                name=target_fname,
                original_name=fname,
                admin_user_id=session.get("admin_user_id"),
                remote_addr=get_remote_address(),
            )
        except Exception as e:
            # Clean up temp file if it still exists
            try:
                temp_save_path.unlink(missing_ok=True)
            except Exception:
                pass
            results.append(
                {
                    "ok": False,
                    "name": fname,
                    "msg": f"Failed to save: {e.__class__.__name__}: {e}",
                    "validation": None,
                }
            )

    tiles = _list_tmp_tiles()

    # Build message with duplicate warning/info
    msg = f"Processed {len(files)} file(s). Uploaded {saved}."
    if overwrites_replaced:
        msg += f" ℹ Replaced {len(overwrites_replaced)} existing temp file(s): {', '.join(overwrites_replaced)}"
    elif overwrites_rejected:
        msg += f" ⚠ WARNING: {len(overwrites_rejected)} file(s) rejected as duplicates: {', '.join(overwrites_rejected)}"
    # If called via fetch/AJAX, return JSON response for client-side reporting
    if request.headers.get("X-Requested-With") == "fetch" or request.is_json:
        # Recompute remaining capacity after saves
        try:
            new_existing_count = len(_iter_tmp_pb_files())
        except Exception:
            new_existing_count = len(tiles)
        return jsonify(
            {
                "ok": saved > 0,
                "message": msg,
                "results": results,
                "processed": len(files),
                "saved": saved,
                "overwrites_rejected": overwrites_rejected,
                "overwrites_replaced": overwrites_replaced,
                "tiles_count": len(tiles),
            }
        )

    return render_template(
        "admin/upload_tiles.html",
        message=msg,
        success=saved > 0,
        results=results,
        tiles=tiles,
        count=len(tiles),
        unique_comments=_unique_tile_comments(tiles),
        checker_version=get_checker_version(),
    )


@bp.get("/admin/upload/settings")
def upload_settings_get():
    """Return current upload settings (JSON)."""
    return jsonify(_load_upload_settings())


@bp.post("/admin/upload/settings")
def upload_settings_post():
    """Update upload settings. Accepts form or JSON with keys max_file_mb, max_batch."""
    if request.is_json:
        payload = request.get_json(silent=True) or {}
    else:
        payload = {
            "max_file_mb": request.form.get("max_file_mb"),
            "max_batch": request.form.get("max_batch"),
        }
    try:
        _save_upload_settings(payload)
        return jsonify({"ok": True, "settings": _load_upload_settings()})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@bp.post("/admin/upload/ingest")
def upload_tiles_ingest():
    name = (request.form.get("name") or "").strip()
    confirm = (request.form.get("confirm") or "").strip() in {"1", "true", "True"}
    if not name or "/" in name or ".." in name or not name.endswith(".pb"):
        abort(400)
    tmp_path = _tmp_upload_dir() / name
    if not is_safe_regular_file(tmp_path, _tmp_upload_dir()):
        abort(404)

    logger = current_app.logger
    logger.debug("Ingest requested for %s (tmp: %s)", name, tmp_path)

    tmp_validation = _load_tmp_validation_cache(tmp_path)
    tmp_public_marker = _tmp_public_marker_path(name)
    submitted_email = ""
    submitted_name = ""
    if tmp_public_marker.exists():
        try:
            marker_data = json.loads(tmp_public_marker.read_text(encoding="utf-8"))
            if marker_data.get("public_submission"):
                submitted_email = (marker_data.get("email") or "").strip()
                submitted_name = re.sub(
                    r"\s+",
                    " ",
                    (marker_data.get("name") or "").strip(),
                )[:120]
        except Exception:
            submitted_email = ""
            submitted_name = ""

    # Parse at tmp first; if parsing fails, don't move
    try:
        tile_preview = _parse_pb_to_tile(tmp_path)
    except Exception as e:
        logger.exception("Failed to parse PB file before ingest: %s", name)
        if request.headers.get("X-Requested-With") == "fetch" or request.is_json:
            return jsonify({"ok": False, "error": f"Parse error: {e}"}), 400
        return redirect(
            url_for(
                "admin.upload_tiles",
                message=f"Failed to parse {name}: {e}",
                success=0,
            )
        )

    canonical_name = _canonical_name_from_tile(tile_preview, name)
    if not canonical_name or "/" in canonical_name or ".." in canonical_name:
        abort(400, description="Unsafe canonical filename.")

    group_key = _build_group_key(
        tile_preview.get("country") or "",
        tile_preview.get("unit") or "",
        tile_preview.get("instance") or "",
        tile_preview.get("subunit") or "",
    )

    # If a current record exists for this webpage_name and no confirm provided, request confirmation
    with get_session() as s:
        webpage_exists = False
        webpage_val = (tile_preview.get("webpage_name") or "").strip()
        if webpage_val:
            webpage_exists = (
                s.query(PBFile.id)
                .filter(
                    PBFile.webpage_name == webpage_val,
                    PBFile.is_current == True,
                )  # noqa: E712
                .first()
                is not None
            )
    if webpage_exists and not confirm:
        # For fetch-based calls, return a 409 to trigger a prompt client-side
        return (
            jsonify(
                {
                    "ok": False,
                    "requires_confirm": True,
                    "name_conflict": False,
                    "webpage_conflict": bool(webpage_exists),
                    "group_conflict": False,
                    "message": "A current record exists for this dataset. Confirm overwrite to proceed.",
                }
            ),
            409,
        )

    # Move into pb_files and ingest into DB
    dest_dir = _pb_folder()
    dest_dir.mkdir(parents=True, exist_ok=True)
    target = dest_dir / canonical_name
    if target.exists() and target.is_symlink():
        abort(400, description="Unsafe destination path.")
    # If there is a current record matching the same webpage_name, archive its file first
    archived_to: Optional[Path] = None
    try:
        with get_session() as s:
            prev_rec = None
            webpage_val = (tile_preview.get("webpage_name") or "").strip()
            if webpage_val:
                prev_rec = (
                    s.query(PBFile)
                    .filter(
                        PBFile.webpage_name == webpage_val,
                        PBFile.is_current == True,
                    )  # noqa: E712
                    .one_or_none()
                )
                if prev_rec:
                    logger.debug(
                        "Archiving previous by webpage_name=%s: %s",
                        webpage_val,
                        prev_rec.path,
                    )
            if prev_rec and prev_rec.path:
                src_path = Path(prev_rec.path)
                if is_safe_regular_file(src_path, _pb_folder()):
                    archive_root = _pb_depr_folder()
                    # Use UTC timestamp-based folder name to keep history
                    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
                    dest_folder = archive_root / ts
                    dest_folder.mkdir(parents=True, exist_ok=True)
                    # Preserve the previous file's own name in the archive
                    try:
                        prev_name = (
                            getattr(prev_rec, "file_name", None)
                            or Path(prev_rec.path).name
                        )
                    except Exception:
                        prev_name = name
                    archived_to = dest_folder / prev_name
                    try:
                        if archived_to.exists():
                            archived_to.unlink()
                    except Exception:
                        logger.warning(
                            "Could not unlink existing archived target before move: %s",
                            archived_to,
                        )
                    shutil.move(str(src_path), str(archived_to))
                    logger.debug("Archived previous file to %s", archived_to)
                    # Update DB path for the old record to point to archived location
                    prev_rec.path = str(archived_to)
                else:
                    logger.debug(
                        "Previous file missing on disk, skip archive: %s", src_path
                    )
            else:
                logger.debug("No previous record found to archive (webpage/group)")
    except Exception as e:
        # Archival failures shouldn't block ingest; proceed with move of new file
        logger.exception("Archival step failed but will proceed with ingest: %s", e)
    try:
        if target.exists() and target.is_symlink():
            raise ValueError("Unsafe destination path")
        if target.exists():
            try:
                target.unlink()
            except Exception:
                logger.warning(
                    "Could not unlink existing target before move: %s", target
                )
        # Use shutil.move to support cross-device moves (copies then removes)
        shutil.move(str(tmp_path), str(target))
        logger.debug("Moved %s to %s", name, target)
    except Exception as e:
        # On failure, return JSON or redirect with error
        logger.exception("Failed to move %s into pb folder", name)
        if request.headers.get("X-Requested-With") == "fetch" or request.is_json:
            return jsonify({"ok": False, "error": f"Failed to move file: {e}"}), 500
        return redirect(
            url_for(
                "admin.upload_tiles",
                message=f"Failed to upload {name}: {e}",
                success=0,
            )
        )
    log_security_event(
        logger,
        "admin_upload_ingested",
        name=canonical_name,
        original_name=name if name != canonical_name else None,
        admin_user_id=session.get("admin_user_id"),
        remote_addr=get_remote_address(),
    )

    # Insert as current version (reuse parsed tile)
    tile = tile_preview
    stat = target.stat()
    file_mtime = datetime.utcfromtimestamp(stat.st_mtime)

    webpage_name = tile.get("webpage_name") or None
    country = tile.get("country") or None
    unit = tile.get("unit") or None
    instance = tile.get("instance") or None
    subunit = tile.get("subunit") or None
    year = tile.get("year_raw")
    description = tile.get("description") or None
    currency = tile.get("currency") or None
    num_votes = int(tile.get("num_votes_raw") or 0)
    num_projects = int(tile.get("num_projects_raw") or 0)
    num_selected_projects_raw = tile.get("num_selected_projects_raw")
    num_selected_projects = (
        int(num_selected_projects_raw)
        if num_selected_projects_raw is not None
        else None
    )
    budget = tile.get("budget_raw")
    vote_type = tile.get("vote_type") or None
    vote_length = tile.get("vote_length_raw")
    fully_funded = bool(tile.get("fully_funded") or False)
    experimental = bool(tile.get("experimental") or False)
    rule_raw = tile.get("rule_raw") or None
    edition = tile.get("edition") or None
    language = tile.get("language") or None
    quality = float(tile.get("quality") or 0.0)
    has_geo = bool(tile.get("has_geo") or False)
    has_category = bool(tile.get("has_category") or False)
    has_beneficiaries = bool(tile.get("has_beneficiaries") or False)

    group_key = _build_group_key(
        country or "",
        unit or "",
        instance or "",
        subunit or "",
    )

    try:
        with get_session() as s:
            prev = None
            if webpage_name:
                prev = (
                    s.query(PBFile)
                    .filter(
                        PBFile.webpage_name == webpage_name,
                        PBFile.is_current == True,
                    )  # noqa: E712
                    .order_by(PBFile.ingested_at.desc())
                    .first()
                )
            supersedes_id = prev.id if prev else None
            if prev:
                prev.is_current = False

            now = datetime.utcnow()
            first_ingested_at = now
            if prev:
                first_ingested_at = (
                    prev.first_ingested_at or prev.ingested_at or now
                )

            rec = PBFile(
                file_name=canonical_name,
                path=str(target),
                country=country,
                unit=unit,
                instance=instance,
                subunit=subunit,
                webpage_name=webpage_name,
                year=year,
                description=description,
                currency=currency,
                num_votes=num_votes,
                num_projects=num_projects,
                num_selected_projects=num_selected_projects,
                budget=budget,
                vote_type=vote_type,
                vote_length=vote_length,
                fully_funded=fully_funded,
                experimental=experimental,
                rule_raw=rule_raw,
                edition=edition,
                language=language,
                quality=quality,
                has_geo=has_geo,
                has_category=has_category,
                has_beneficiaries=has_beneficiaries,
                min_length=tile.get("min_length"),
                max_length=tile.get("max_length"),
                min_sum_points=tile.get("min_sum_points"),
                max_sum_points=tile.get("max_sum_points"),
                max_sum_cost=tile.get("max_sum_cost"),
                max_sum_cost_per_category=tile.get("max_sum_cost_per_category"),
                max_total_cost=tile.get("max_total_cost"),
                file_mtime=file_mtime,
                ingested_at=now,
                first_ingested_at=first_ingested_at,
                is_first_addition=pb_service.compute_is_first_addition(
                    s, canonical_name, webpage_name
                ),
                is_current=True,
                supersedes_id=supersedes_id,
                group_key=group_key,
                search_text_norm=pb_service.build_pbfile_search_text_norm(
                    canonical_name,
                    webpage_name,
                    description,
                    country,
                    unit,
                    instance,
                    subunit,
                ),
            )
            s.add(rec)
            s.flush()  # ensure rec.id is available

            if tmp_validation is not None:
                issue_counts = count_issues(tmp_validation)
                _upsert_db_validation_cache(
                    s,
                    rec,
                    tmp_validation,
                    _checker_status_from_validation(tmp_validation),
                    issue_counts["errors"],
                    issue_counts["warnings"],
                )

            # Insert comments for the new record (active)
            try:
                comments = tile.get("comments") or []
                for idx_c, text in enumerate(comments, start=1):
                    if not text:
                        continue
                    s.add(
                        PBComment(
                            file_id=rec.id, idx=idx_c, text=str(text), is_active=True
                        )
                    )
            except Exception:
                # Do not fail the upload if comment insert has an issue
                pass

            # Insert categories/beneficiaries for the new record (active)
            try:
                # categories: counts keyed by normalized token; use display map for value
                cat_counts = tile.get("categories_counts") or {}
                cat_disp = tile.get("categories_display") or {}
                for norm, cnt in cat_counts.items():
                    norm_str = str(norm).strip().lower()
                    if not norm_str:
                        continue
                    display = cat_disp.get(norm_str, norm_str)
                    s.add(
                        PBCategory(
                            file_id=rec.id,
                            value=str(display),
                            norm=norm_str,
                            count_in_file=int(cnt or 1),
                            is_active=True,
                        )
                    )
                # beneficiaries
                beneficiaries_counts = tile.get("beneficiaries_counts") or {}
                beneficiaries_display = tile.get("beneficiaries_display") or {}
                for norm, cnt in beneficiaries_counts.items():
                    norm_str = str(norm).strip().lower()
                    if not norm_str:
                        continue
                    display = beneficiaries_display.get(norm_str, norm_str)
                    s.add(
                        PBBeneficiary(
                            file_id=rec.id,
                            value=str(display),
                            norm=norm_str,
                            count_in_file=int(cnt or 1),
                            is_active=True,
                        )
                    )
            except Exception:
                # non-fatal if categories/beneficiaries fail to insert
                pass

            # Deactivate comments from the previous current version (if any)
            if prev:
                try:
                    s.query(PBComment).filter(PBComment.file_id == prev.id).update(
                        {PBComment.is_active: False}, synchronize_session=False
                    )
                except Exception:
                    pass
                try:
                    s.query(PBCategory).filter(PBCategory.file_id == prev.id).update(
                        {PBCategory.is_active: False}, synchronize_session=False
                    )
                except Exception:
                    pass
                try:
                    s.query(PBBeneficiary).filter(
                        PBBeneficiary.file_id == prev.id
                    ).update(
                        {PBBeneficiary.is_active: False}, synchronize_session=False
                    )
                except Exception:
                    pass
    except Exception as e:
        logger.exception("DB error while ingesting %s", name)
        if request.headers.get("X-Requested-With") == "fetch" or request.is_json:
            return jsonify({"ok": False, "error": f"DB error during upload: {e}"}), 500
        return redirect(
            url_for(
                "admin.upload_tiles",
                message=f"Failed to upload {name}: {e}",
                success=0,
            )
        )

    try:
        pb_service.invalidate_caches()
    except Exception:
        pass

    if submitted_email:
        _send_upload_template_mail(
            event="upload_accepted",
            recipient_email=submitted_email,
            recipient_name=submitted_name,
            file_names=[canonical_name],
            reason="Admin accepted and published a public upload.",
            admin_user_id=session.get("admin_user_id"),
        )

    try:
        _tmp_validation_cache_path(name).unlink(missing_ok=True)
    except Exception:
        pass
    try:
        tmp_public_marker.unlink(missing_ok=True)
    except Exception:
        pass

    # Trigger rebuild of all_pb_files.zip in background if the set changed.
    # Bulk upload flow can defer this and call a single trigger at the end.
    defer_export = (request.form.get("defer_export") or "").strip().lower() in {
        "1",
        "true",
        "yes",
    }
    if not defer_export:
        try:
            export_service.trigger_build_if_changed_background()
        except Exception:
            pass

    # Pre-compute visualization data for the new file in background
    try:
        with get_session() as s:
            new_file = s.query(PBFile).filter(
                PBFile.file_name == canonical_name,
                PBFile.is_current == True
            ).first()
            if new_file and target.exists():
                logger.debug("Pre-computing visualization for %s", canonical_name)
                get_or_compute_visualization_data(
                    file_id=new_file.id,
                    filename=canonical_name,
                    file_path=target,
                    file_mtime=file_mtime,
                    session=s,
                )
                logger.debug("Visualization computed for %s", canonical_name)
    except Exception as e:
        # Non-fatal - visualization will be computed on first view
        logger.warning(
            "Failed to pre-compute visualization for %s: %s",
            canonical_name,
            e,
        )

    # If called via fetch, return JSON ok; otherwise redirect with a message
    if request.headers.get("X-Requested-With") == "fetch" or request.is_json:
        return jsonify({"ok": True, "message": f"Uploaded {canonical_name}."})
    return redirect(
        url_for(
            "admin.upload_tiles",
            message=f"Uploaded {canonical_name}.",
            success=1,
        )
    )


@bp.post("/admin/upload/trigger-export-rebuild")
def upload_trigger_export_rebuild():
    """Trigger a single background rebuild of all_pb_files.zip."""
    try:
        export_service.trigger_build_if_changed_background()
    except Exception:
        return jsonify({"ok": False, "error": "Failed to trigger export rebuild"}), 500
    return jsonify({"ok": True})


@bp.post("/admin/upload/delete")
def upload_tiles_delete():
    # Support both single file deletion and batch deletion
    # Single file: name parameter
    # Batch: files[] parameter (JSON array or multiple form fields)

    tmp_dir = _tmp_upload_dir()
    files_to_delete = []

    # Check if it's a batch delete request
    if request.is_json:
        data = request.get_json()
        files_to_delete = data.get("files", [])
    else:
        # Check for 'files' parameter (could be multiple)
        files_param = request.form.getlist("files")
        if files_param:
            files_to_delete = files_param
        else:
            # Fallback to single 'name' parameter
            name = (request.form.get("name") or "").strip()
            if name:
                files_to_delete = [name]

    if not files_to_delete:
        if request.headers.get("X-Requested-With") == "fetch" or request.is_json:
            return jsonify({"error": "No files specified"}), 400
        abort(400)

    deleted_count = 0
    errors = []

    for name in files_to_delete:
        name = name.strip()
        if not name or "/" in name or ".." in name:
            errors.append(f"Invalid filename: {name}")
            continue

        p = tmp_dir / name
        if is_safe_regular_file(p, tmp_dir):
            try:
                p.unlink()
                # Also remove the cached validation file if it exists
                validation_cache_path = _tmp_validation_cache_path(name)
                if validation_cache_path.exists():
                    validation_cache_path.unlink()
                # Remove public submission sidecar if present
                public_marker = _tmp_public_marker_path(name)
                if public_marker.exists():
                    public_marker.unlink()
                deleted_count += 1
                log_security_event(
                    current_app.logger,
                    "admin_temp_deleted",
                    name=name,
                    admin_user_id=session.get("admin_user_id"),
                    remote_addr=get_remote_address(),
                )
            except Exception as e:
                errors.append(f"Failed to delete {name}: {str(e)}")
        else:
            errors.append(f"File not found: {name}")

    # If called via fetch/AJAX, return JSON response
    if request.headers.get("X-Requested-With") == "fetch" or request.is_json:
        return jsonify(
            {"ok": deleted_count > 0, "deleted": deleted_count, "errors": errors}
        )

    # Otherwise redirect with message
    if deleted_count > 0:
        message = f"Deleted {deleted_count} file{'s' if deleted_count != 1 else ''}."
        if errors:
            message += f" {len(errors)} error(s) occurred."
        return redirect(url_for("admin.upload_tiles", message=message, success=1))
    else:
        return redirect(
            url_for("admin.upload_tiles", message="Failed to delete files.", success=0)
        )


@bp.get("/admin/upload/download/<path:name>")
def upload_tiles_download(name: str):
    if not name or "/" in name or ".." in name or not name.endswith(".pb"):
        abort(400)
    p = _tmp_upload_dir() / name
    if not is_safe_regular_file(p, _tmp_upload_dir()):
        abort(404)
    return send_file(p, as_attachment=True)


# --- Admin background zipping for selected temp files ---
_ADMIN_ZIP_LOCK = threading.Lock()
_ADMIN_JOBS: dict[str, dict] = {}


def _admin_zip_jobs_dir() -> Path:
    # Keep admin zipping job artifacts out of the repo; place in system temp
    d = Path(tempfile.gettempdir()) / "pabulib_admin_zip_jobs"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _admin_write_progress(token: str, data: dict) -> None:
    try:
        p = _admin_zip_jobs_dir() / f"{token}.json"
        with p.open("w", encoding="utf-8") as f:
            json.dump(data, f)
    except Exception:
        pass


def _admin_read_progress(token: str) -> dict | None:
    p = _admin_zip_jobs_dir() / f"{token}.json"
    if not p.exists():
        return None
    try:
        with p.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _admin_cleanup_jobs(max_age_seconds: int = 60 * 30) -> None:
    try:
        now = datetime.utcnow().timestamp()
        for fp in _admin_zip_jobs_dir().glob("*"):
            try:
                if not fp.exists():
                    continue
                age = now - fp.stat().st_mtime
                if age > max_age_seconds:
                    if fp.is_file():
                        fp.unlink(missing_ok=True)
            except Exception:
                continue
    except Exception:
        pass


def _admin_build_zip_background(
    token: str, files: list[Path], download_name: str
) -> None:
    try:
        out_zip = _admin_zip_jobs_dir() / f"{token}.zip"
        total = max(1, len(files))
        progress = {
            "token": token,
            "total": total,
            "current": 0,
            "percent": 0,
            "status": "starting",
            "current_name": None,
            "done": False,
            "error": None,
            "download_name": download_name,
        }
        _admin_write_progress(token, progress)

        with zipfile.ZipFile(out_zip, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            for idx, p in enumerate(files, start=1):
                name = p.name
                progress.update(
                    {
                        "status": "zipping",
                        "current_name": name,
                        "current": idx - 1,
                        "percent": int(((idx - 1) / total) * 100),
                    }
                )
                _admin_write_progress(token, progress)
                zf.write(p, arcname=name)
                progress.update({"current": idx, "percent": int((idx / total) * 100)})
                _admin_write_progress(token, progress)

        progress.update({"done": True, "status": "ready", "percent": 100})
        _admin_write_progress(token, progress)
        with _ADMIN_ZIP_LOCK:
            _ADMIN_JOBS[token] = {
                "file_path": str(out_zip),
                "download_name": download_name,
            }
    except Exception as e:
        progress = {
            "token": token,
            "total": len(files),
            "current": 0,
            "percent": 0,
            "status": "error",
            "current_name": None,
            "done": False,
            "error": f"Zip error: {e}",
            "download_name": download_name,
        }
        _admin_write_progress(token, progress)


@bp.post("/admin/upload/download-selected/start")
def upload_tiles_download_selected_start():
    """Start background zipping for selected temp upload files.
    JSON body: { files: ["name1.pb", ...] }
    """
    _admin_cleanup_jobs()
    try:
        payload = request.get_json(silent=True) or {}
        names = payload.get("files") or []
        names = [str(n).strip() for n in names if isinstance(n, str) and n.strip()]
    except Exception:
        names = []
    if not names:
        return jsonify({"ok": False, "error": "No files provided"}), 400
    tmp = _tmp_upload_dir()
    files: list[Path] = []
    for n in names:
        if not n.endswith(".pb") or "/" in n or ".." in n:
            continue
        p = tmp / n
        if is_safe_regular_file(p, tmp):
            files.append(p)
    if not files:
        return jsonify({"ok": False, "error": "Files not found"}), 404
    token = uuid.uuid4().hex
    download_name = (
        f"temp_selected_{len(files)}_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.zip"
    )
    _admin_write_progress(
        token,
        {
            "token": token,
            "total": len(files),
            "current": 0,
            "percent": 0,
            "status": "queued",
            "current_name": None,
            "done": False,
            "error": None,
            "download_name": download_name,
        },
    )
    t = threading.Thread(
        target=_admin_build_zip_background,
        args=(token, files, download_name),
        daemon=True,
    )
    t.start()
    return jsonify(
        {
            "ok": True,
            "token": token,
            "progress_url": url_for(
                "admin.upload_tiles_download_progress", token=token
            ),
            "file_url": url_for("admin.upload_tiles_download_file", token=token),
        }
    )


@bp.get("/admin/upload/download-selected/progress/<token>")
def upload_tiles_download_progress(token: str):
    data = _admin_read_progress(token)
    if not data:
        return jsonify({"ok": False, "error": "Not found"}), 404
    return jsonify({"ok": True, **data})


@bp.get("/admin/upload/download-selected/file/<token>")
def upload_tiles_download_file(token: str):
    data = _admin_read_progress(token)
    if not data or not data.get("done"):
        abort(404)
    with _ADMIN_ZIP_LOCK:
        job = _ADMIN_JOBS.get(token)
    file_path = None
    if job and job.get("file_path"):
        file_path = Path(job["file_path"])
    else:
        p = _admin_zip_jobs_dir() / f"{token}.zip"
        if p.exists():
            file_path = p
    if not file_path or not is_safe_regular_file(file_path, _admin_zip_jobs_dir()):
        abort(404)
    # Add snapshot information if available
    response = send_file(
        file_path,
        as_attachment=True,
        download_name=data.get("download_name") or "temp_selected.zip",
    )

    # For admin temp downloads, we could create snapshots, but these are usually temporary files
    # So we'll skip snapshot creation to avoid cluttering the snapshot system

    return response


@bp.post("/admin/upload/validate")
def upload_tiles_validate():
    """Validate uploaded files with progress tracking.
    Expects JSON: { "files": ["file1.pb", "file2.pb", ...] }
    Returns progress and validation results for each file.
    """
    if not request.is_json:
        return jsonify({"error": "JSON required"}), 400

    data = request.get_json()
    files_to_validate = data.get("files", [])

    if not files_to_validate:
        return jsonify({"error": "No files specified"}), 400

    tmp_dir = _tmp_upload_dir()
    total = len(files_to_validate)
    results = []

    for idx, fname in enumerate(files_to_validate):
        fname = fname.strip()
        if not fname or "/" in fname or ".." in fname or not fname.endswith(".pb"):
            results.append({"file": fname, "ok": False, "error": "Invalid filename"})
            continue

        file_path = tmp_dir / fname
        if not is_safe_regular_file(file_path, tmp_dir):
            results.append({"file": fname, "ok": False, "error": "File not found"})
            continue

        # Parse file to get metadata including webpage_name
        tile_data = None
        try:
            tile_data = _parse_pb_to_tile(file_path)
        except Exception:
            # Continue with validation even if parsing fails
            pass

        # Print progress to console for server logs
        webpage_name = tile_data.get("webpage_name") if tile_data else fname
        current_app.logger.info(f"Processing file: `{webpage_name}`...")

        # Check for cached validation first
        validation_cache_path = _tmp_validation_cache_path(fname)
        validation = _load_tmp_validation_cache(file_path)

        # If no cached validation, validate now
        if validation is None:
            try:
                validation = validate_pb_file(file_path)
                # Cache the result
                try:
                    import json

                    with open(validation_cache_path, "w") as f:
                        json.dump(validation, f)
                except Exception:
                    pass
            except Exception as e:
                validation = {
                    "valid": False,
                    "errors": None,
                    "warnings": None,
                    "error_message": f"Validation error: {e.__class__.__name__}: {str(e)}. This file cannot be checked and is likely corrupted or malformed.",
                }

        # Include webpage_name and title in the response for progress display
        result = {
            "file": fname,
            "name": fname,  # Keep for compatibility
            "ok": True,
            "validation": validation,
            "progress": {"current": idx + 1, "total": total},
        }

        # Add parsed metadata if available
        if tile_data:
            result["webpage_name"] = tile_data.get("webpage_name", "")
            result["title"] = tile_data.get("title", "")

        results.append(result)

    return jsonify({"ok": True, "results": results, "total": total})


@bp.post("/admin/upload/validate_single")
def upload_tiles_validate_single():
    """Validate a single uploaded file with metadata.
    Expects JSON: { "file": "filename.pb" }
    Returns file metadata and validation results.
    """
    if not request.is_json:
        return jsonify({"error": "JSON required"}), 400

    data = request.get_json()
    fname = data.get("file", "").strip()

    if not fname or "/" in fname or ".." in fname or not fname.endswith(".pb"):
        return jsonify({"error": "Invalid filename"}), 400

    tmp_dir = _tmp_upload_dir()
    file_path = tmp_dir / fname

    if not is_safe_regular_file(file_path, tmp_dir):
        return jsonify({"error": "File not found"}), 404

    # Parse file to get metadata including webpage_name
    tile_data = None
    try:
        tile_data = _parse_pb_to_tile(file_path)
    except Exception as e:
        return (
            jsonify(
                {
                    "error": f"Parse error: {e.__class__.__name__}: {str(e)}",
                    "file": fname,
                    "ok": False,
                }
            ),
            400,
        )

    # Check for cached validation first
    validation_cache_path = _tmp_validation_cache_path(fname)
    validation = _load_tmp_validation_cache(file_path)

    # If no cached validation, validate now
    if validation is None:
        try:
            validation = validate_pb_file(file_path)
            # Cache the result
            try:
                import json

                with open(validation_cache_path, "w") as f:
                    json.dump(validation, f)
            except Exception:
                pass
        except Exception as e:
            validation = {
                "valid": False,
                "errors": None,
                "warnings": None,
                "error_message": f"Validation error: {str(e)}. This file cannot be checked and is likely corrupted or malformed.",
            }

    # Return comprehensive result
    result = {
        "file": fname,
        "name": fname,
        "ok": True,
        "validation": validation,
        "webpage_name": tile_data.get("webpage_name", "") if tile_data else "",
        "title": tile_data.get("title", "") if tile_data else "",
        "description": tile_data.get("description", "") if tile_data else "",
    }

    return jsonify(result)


@bp.post("/admin/upload/preview_data")
def upload_tiles_preview_data():
    """Return parsed preview data (meta, projects, votes) for a tmp file.
    Expects JSON: {"file": "filename.pb"}
    Optional JSON keys: "project_limit", "vote_limit" (integer or "all").
    Returns meta_items plus project/vote table rows limited per request.
    """
    if not request.is_json:
        return jsonify({"error": "JSON required"}), 400

    data = request.get_json()
    fname = (data.get("file") or "").strip()

    if not fname or "/" in fname or ".." in fname or not fname.endswith(".pb"):
        return jsonify({"error": "Invalid filename"}), 400

    tmp_dir = _tmp_upload_dir()
    file_path = tmp_dir / fname

    if not is_safe_regular_file(file_path, tmp_dir):
        return jsonify({"error": "File not found"}), 404

    try:
        with file_path.open("r", encoding="utf-8", newline="") as fh:
            lines = [line.rstrip("\n") for line in fh]
        meta, projects, votes, _votes_in_proj, _scores_in_proj = _parse_pb_lines(lines)
    except Exception as e:
        return jsonify({"error": f"Parse error: {e}"}), 400

    def _order_cols(all_keys: list, preferred: list) -> list:
        seen: set = set()
        cols: list = []
        for k in preferred:
            if k in all_keys and k not in seen:
                cols.append(k)
                seen.add(k)
        for k in sorted(all_keys):
            if k not in seen:
                cols.append(k)
                seen.add(k)
        return cols

    DEFAULT_PREVIEW_ROWS = 5

    def _parse_limit(value: Any, total_rows: int) -> int:
        if total_rows <= 0:
            return 0
        if isinstance(value, str) and value.strip().lower() == "all":
            return total_rows
        try:
            parsed = int(value)
        except Exception:
            parsed = DEFAULT_PREVIEW_ROWS
        return max(1, min(parsed, total_rows))

    # ---- META ----
    preferred_meta = [
        "country", "unit", "city", "district", "subunit", "instance",
        "year", "date_begin", "date_end", "budget", "currency",
        "num_projects", "num_votes", "vote_type", "rule", "description", "comment",
    ]
    meta_order = {k: i for i, k in enumerate(preferred_meta)}
    meta_items = sorted(
        list(meta.items()),
        key=lambda kv: (kv[0] not in meta_order, meta_order.get(kv[0], 9999), kv[0]),
    )

    # ---- PROJECTS ----
    project_rows_raw: List[Dict[str, Any]] = []
    project_keys: set = set()
    for pid, row in projects.items():
        r = dict(row)
        r.setdefault("project_id", pid)
        project_rows_raw.append(r)
        project_keys.update(r.keys())
    preferred_proj = [
        "project_id", "name", "title", "cost", "score",
        "votes", "selected", "category", "district", "description",
    ]
    project_columns = _order_cols(list(project_keys), preferred_proj)

    # ---- VOTES ----
    vote_rows_raw: List[Dict[str, Any]] = []
    vote_keys: set = set()
    for vid, row in votes.items():
        r = {"voter_id": vid}
        r.update(row)
        vote_rows_raw.append(r)
        vote_keys.update(r.keys())
    preferred_votes = [
        "voter_id", "vote", "ranking", "points", "weight",
        "age", "gender", "district",
    ]
    vote_columns = _order_cols(list(vote_keys), preferred_votes)

    def _serialise_row(row: dict, cols: list) -> list:
        return [str(row.get(c, "")) for c in cols]

    project_limit = _parse_limit(data.get("project_limit"), len(project_rows_raw))
    vote_limit = _parse_limit(data.get("vote_limit"), len(vote_rows_raw))

    return jsonify({
        "ok": True,
        "file": fname,
        "default_preview_rows": DEFAULT_PREVIEW_ROWS,
        "meta_items": [[str(k), str(v)] for k, v in meta_items],
        "project_columns": project_columns,
        "project_rows": [_serialise_row(r, project_columns) for r in project_rows_raw[:project_limit]],
        "total_projects": len(project_rows_raw),
        "project_limit": project_limit,
        "vote_columns": vote_columns,
        "vote_rows": [_serialise_row(r, vote_columns) for r in vote_rows_raw[:vote_limit]],
        "total_votes": len(vote_rows_raw),
        "vote_limit": vote_limit,
    })


def _to_sorted_lines_meta(meta: Dict[str, Any]) -> List[str]:
    return [f"{k} = {meta.get(k, '')}" for k in sorted(meta.keys())]


def _to_sorted_lines_projects(projects: Dict[str, Dict[str, Any]]) -> List[str]:
    lines: List[str] = []
    for pid in sorted(projects.keys(), key=lambda x: str(x)):
        row = projects.get(pid) or {}
        lines.append(f"[project_id={pid}]")
        for k in sorted(row.keys()):
            lines.append(f"  {k} = {row.get(k, '')}")
    return lines


def _unified_text_diff(old_lines: List[str], new_lines: List[str], *, from_name: str, to_name: str, max_lines: int = 1200) -> Dict[str, Any]:
    diff_lines = list(
        difflib.unified_diff(
            old_lines,
            new_lines,
            fromfile=from_name,
            tofile=to_name,
            lineterm="",
            n=3,
        )
    )
    total_lines = len(diff_lines)
    truncated = total_lines > max_lines
    shown = diff_lines[:max_lines] if truncated else diff_lines
    return {
        "text": "\n".join(shown),
        "has_changes": total_lines > 0,
        "truncated": truncated,
        "total_lines": total_lines,
    }


@bp.post("/admin/upload/diff_data")
def upload_tiles_diff_data():
    """Return unified diff for META and PROJECTS between temp file and current file.
    Expects JSON: {"file": "filename.pb"}
    """
    if not request.is_json:
        return jsonify({"error": "JSON required"}), 400

    data = request.get_json(silent=True) or {}
    fname = (data.get("file") or "").strip()

    if not fname or "/" in fname or ".." in fname or not fname.endswith(".pb"):
        return jsonify({"error": "Invalid filename"}), 400

    tmp_dir = _tmp_upload_dir()
    tmp_path = tmp_dir / fname
    if not is_safe_regular_file(tmp_path, tmp_dir):
        return jsonify({"error": "File not found"}), 404

    try:
        tmp_tile = _parse_pb_to_tile(tmp_path)
    except Exception as e:
        return jsonify({"error": f"Parse error (temp): {e}"}), 400

    webpage_name = (tmp_tile.get("webpage_name") or "").strip()
    if not webpage_name:
        return jsonify(
            {
                "ok": True,
                "file": fname,
                "webpage_name": "",
                "has_conflict": False,
                "message": "No webpage_name in META. Cannot compare with current dataset.",
            }
        )

    with get_session() as s:
        current_row = (
            s.query(PBFile)
            .filter(
                PBFile.webpage_name == webpage_name,
                PBFile.is_current == True,
            )  # noqa: E712
            .one_or_none()
        )

    if not current_row or not current_row.path:
        return jsonify(
            {
                "ok": True,
                "file": fname,
                "webpage_name": webpage_name,
                "has_conflict": False,
                "message": "No current dataset found for this webpage_name.",
            }
        )

    current_path = Path(current_row.path)
    if not current_path.exists() or not current_path.is_file():
        return jsonify({"error": "Current dataset file is missing on disk."}), 404

    try:
        with current_path.open("r", encoding="utf-8", newline="") as fh_old:
            old_lines = [line.rstrip("\n") for line in fh_old]
        old_meta, old_projects, _old_votes, _a, _b = _parse_pb_lines(old_lines)
    except Exception as e:
        return jsonify({"error": f"Parse error (current): {e}"}), 400

    try:
        with tmp_path.open("r", encoding="utf-8", newline="") as fh_new:
            new_lines = [line.rstrip("\n") for line in fh_new]
        new_meta, new_projects, _new_votes, _c, _d = _parse_pb_lines(new_lines)
    except Exception as e:
        return jsonify({"error": f"Parse error (temp): {e}"}), 400

    meta_diff = _unified_text_diff(
        _to_sorted_lines_meta(old_meta),
        _to_sorted_lines_meta(new_meta),
        from_name=f"current:{current_path.name} META",
        to_name=f"temp:{tmp_path.name} META",
        max_lines=800,
    )
    projects_diff = _unified_text_diff(
        _to_sorted_lines_projects(old_projects),
        _to_sorted_lines_projects(new_projects),
        from_name=f"current:{current_path.name} PROJECTS",
        to_name=f"temp:{tmp_path.name} PROJECTS",
        max_lines=1200,
    )

    return jsonify(
        {
            "ok": True,
            "file": fname,
            "webpage_name": webpage_name,
            "has_conflict": True,
            "current_file": current_path.name,
            "meta_diff": meta_diff,
            "projects_diff": projects_diff,
        }
    )


@bp.get("/admin/upload/check")
def upload_tiles_check():
    """Check if ingesting a given temp file would overwrite an existing current record.
    Returns JSON {exists: bool, name: str, group_key: str | None}.
    """
    name = (request.args.get("name") or "").strip()
    if not name or "/" in name or ".." in name or not name.endswith(".pb"):
        return jsonify({"error": "invalid name"}), 400
    tmp_path = _tmp_upload_dir() / name
    if not is_safe_regular_file(tmp_path, _tmp_upload_dir()):
        return jsonify({"error": "not found"}), 404
    try:
        tile_preview = _parse_pb_to_tile(tmp_path)
    except Exception:
        tile_preview = {"webpage_name": ""}
    webpage_exists = False
    with get_session() as s:
        webpage_val = (tile_preview.get("webpage_name") or "").strip()
        if webpage_val:
            webpage_exists = (
                s.query(PBFile.id)
                .filter(
                    PBFile.webpage_name == webpage_val,
                    PBFile.is_current == True,
                )  # noqa: E712
                .first()
                is not None
            )
    return jsonify(
        {
            "exists": bool(webpage_exists),
            "name_conflict": False,
            "webpage_conflict": bool(webpage_exists),
            "group_conflict": False,
            "name": name,
            "group_key": None,
        }
    )


@bp.route("/admin/files/edit/<path:name>", methods=["GET", "POST"])
def admin_edit_file(name: str):
    if not name or "/" in name or ".." in name or not name.endswith(".pb"):
        abort(400)

    logger = current_app.logger
    error: Optional[str] = None
    warning: Optional[str] = None
    validation: Optional[Dict[str, Any]] = None
    validation_summary: Optional[str] = None
    requires_confirm = False

    with get_session() as s:
        rec = (
            s.query(PBFile)
            .filter(PBFile.file_name == name, PBFile.is_current == True)  # noqa: E712
            .one_or_none()
        )
        file_info = (
            {
                "id": rec.id,
                "file_name": rec.file_name,
                "path": rec.path,
                "webpage_name": rec.webpage_name,
                "file_mtime": rec.file_mtime,
                "ingested_at": rec.ingested_at,
            }
            if rec
            else None
        )

    if not file_info:
        abort(404)

    source_path = Path(str(file_info["path"]))
    if not is_safe_regular_file(source_path, _pb_folder()):
        abort(404)

    if request.method == "GET":
        try:
            content = source_path.read_text(encoding="utf-8")
        except Exception as e:
            content = ""
            error = f"Unable to read file: {e}"
        msg = request.args.get("message")
        succ = request.args.get("success")
        success = succ in {"1", "true", "True"} if succ is not None else None
        return render_template(
            "admin/file_editor.html",
            file=file_info,
            content=content,
            error=error,
            message=msg,
            success=success,
            warning=warning,
            validation=validation,
            validation_summary=validation_summary,
            requires_confirm=requires_confirm,
        )

    content = request.form.get("content")
    confirm = (request.form.get("confirm") or "").strip() in {"1", "true", "True"}
    if content is None:
        abort(400)
    if len(content.encode("utf-8")) > MAX_PB_FILE_SIZE:
        error = "Edited file is too large. Maximum allowed size is 10 MB."

    tmp_dir = _tmp_upload_dir()
    staging_path = tmp_dir / f".edit_{uuid.uuid4().hex}.pb"
    tile_preview: Optional[Dict[str, Any]] = None

    if error is None:
        try:
            staging_path.write_text(content, encoding="utf-8", newline="")
            file_ok, file_error = inspect_uploaded_file(staging_path)
            if not file_ok:
                error = file_error or "Edited file did not pass security inspection."
            formula_hits = (
                detect_formula_injection_cells(staging_path) if error is None else []
            )
            if formula_hits:
                error = "Potential spreadsheet formula content detected at " + ", ".join(
                    formula_hits
                )
            if error is None:
                tile_preview = _parse_pb_to_tile(staging_path)
        except Exception as e:
            error = f"Parse error: {e}"

    if error is None and tile_preview is not None:
        try:
            validation = validate_pb_file(staging_path)
            validation_summary = format_validation_summary(validation)
        except Exception as e:
            validation = {"error_message": str(e)}
            validation_summary = f"Checker failed: {e}"

        with get_session() as s:
            current_rec = (
                s.query(PBFile)
                .filter(PBFile.file_name == name, PBFile.is_current == True)  # noqa: E712
                .one_or_none()
            )
            webpage_val = (tile_preview.get("webpage_name") or "").strip()
            conflict = None
            if current_rec and webpage_val:
                conflict = (
                    s.query(PBFile)
                    .filter(
                        PBFile.webpage_name == webpage_val,
                        PBFile.is_current == True,
                        PBFile.id != current_rec.id,
                    )  # noqa: E712
                    .first()
                )
        if conflict and not confirm:
            error = (
                f"Edited META resolves to webpage_name '{webpage_val}', "
                "which belongs to another current file. Confirm to save anyway."
            )
            requires_confirm = True

    if error is None and tile_preview is not None:
        archived_to: Optional[Path] = None
        target = source_path
        try:
            if target.exists() and target.is_symlink():
                raise ValueError("Unsafe destination path")
            if not is_safe_regular_file(source_path, _pb_folder()):
                raise ValueError("Current file is missing or outside the PB folder")
            ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
            dest_folder = _pb_depr_folder() / f"edited_{ts}"
            dest_folder.mkdir(parents=True, exist_ok=True)
            archived_to = dest_folder / name
            if archived_to.exists():
                archived_to.unlink()
            shutil.move(str(source_path), str(archived_to))
            shutil.move(str(staging_path), str(target))

            new_file_id: Optional[int] = None
            file_mtime: Optional[datetime] = None
            with get_session() as s:
                existing_rec = (
                    s.query(PBFile)
                    .filter(
                        PBFile.id == int(file_info["id"]),
                        PBFile.is_current == True,
                    )  # noqa: E712
                    .one_or_none()
                )
                if existing_rec is None:
                    raise ValueError("Current database record changed while saving")
                new_rec = _create_replacement_record(
                    s,
                    existing_rec,
                    file_name=name,
                    target=target,
                    tile=tile_preview,
                    archived_to=archived_to,
                    validation=validation,
                )
                new_file_id = new_rec.id
                file_mtime = new_rec.file_mtime

            try:
                pb_service.invalidate_caches()
            except Exception:
                pass
            try:
                export_service.trigger_build_if_changed_background()
            except Exception:
                pass
            try:
                if new_file_id is not None and file_mtime is not None:
                    with get_session() as s:
                        get_or_compute_visualization_data(
                            file_id=new_file_id,
                            filename=name,
                            file_path=target,
                            file_mtime=file_mtime,
                            session=s,
                        )
            except Exception as e:
                logger.warning(
                    "Failed to pre-compute visualization for edited file %s: %s",
                    name,
                    e,
                )
            log_security_event(
                logger,
                "admin_file_edited",
                name=name,
                admin_user_id=session.get("admin_user_id"),
                remote_addr=get_remote_address(),
            )
            return redirect(
                url_for(
                    "admin.admin_edit_file",
                    name=name,
                    message=f"Saved {name}.",
                    success=1,
                )
            )
        except Exception as e:
            logger.exception("Failed to save edited PB file: %s", name)
            try:
                if archived_to and archived_to.exists():
                    if target.exists() and not target.is_symlink():
                        target.unlink()
                    shutil.move(str(archived_to), str(target))
            except Exception:
                logger.exception("Failed to restore original PB file after save error")
            error = f"Failed to save file: {e}"

    try:
        staging_path.unlink(missing_ok=True)
    except Exception:
        pass

    return render_template(
        "admin/file_editor.html",
        file=file_info,
        content=content,
        error=error,
        message=None,
        success=False,
        warning=warning,
        validation=validation,
        validation_summary=validation_summary,
        requires_confirm=requires_confirm,
    )


@bp.post("/admin/files/delete")
def admin_delete_file():
    name = (request.form.get("name") or "").strip()
    if not name or "/" in name or ".." in name:
        abort(400)
    from .utils.pb_utils import pb_depreciated_folder as _pb_depr_folder

    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    archived = None
    deleted_records = 0
    errors: list[str] = []
    with get_session() as s:
        try:
            recs: list[PBFile] = (
                s.query(PBFile)
                .filter(
                    PBFile.file_name == name, PBFile.is_current == True
                )  # noqa: E712
                .all()
            )
        except Exception as e:
            current_app.logger.exception("Delete query failed for %s", name)
            if request.headers.get("X-Requested-With") == "fetch":
                return (
                    jsonify(
                        {"ok": False, "error": f"DB error while locating file: {e}"}
                    ),
                    500,
                )
            return redirect(
                url_for(
                    "admin.admin_dashboard",
                    message=f"Failed to delete {name}: DB error while locating file.",
                    success=0,
                )
            )
        if not recs:
            if request.headers.get("X-Requested-With") == "fetch":
                return jsonify({"ok": False, "error": "Not found or not current"}), 404
            return redirect(
                url_for("admin.admin_dashboard", message="File not found.", success=0)
            )
        # Try to archive on-disk file(s) if present (handle duplicates defensively)
        for rec in recs:
            try:
                if rec.path:
                    src = Path(rec.path)
                    if is_safe_regular_file(src, _pb_folder()):
                        dest_dir = _pb_depr_folder() / ts
                        dest_dir.mkdir(parents=True, exist_ok=True)
                        dest = dest_dir / Path(rec.path).name
                        try:
                            if dest.exists():
                                dest.unlink()
                        except Exception:
                            pass
                        shutil.move(str(src), str(dest))
                        archived = str(dest)
                # Update DB: mark not current and update path if archived
                rec.is_current = False
                if archived:
                    rec.path = archived
                deleted_records += 1
                # Deactivate comments associated with this record
                try:
                    s.query(PBComment).filter(PBComment.file_id == rec.id).update(
                        {PBComment.is_active: False}, synchronize_session=False
                    )
                except Exception:
                    pass
            except Exception as e:
                current_app.logger.exception(
                    "Archival failed during single delete for %s (id=%s)",
                    name,
                    getattr(rec, "id", "?"),
                )
                errors.append(str(e))
    try:
        pb_service.invalidate_caches()
    except Exception:
        pass
    # Trigger rebuild of all_pb_files.zip in background if the set changed
    try:
        export_service.trigger_build_if_changed_background()
    except Exception:
        pass
    if request.headers.get("X-Requested-With") == "fetch":
        if errors:
            return jsonify(
                {"ok": True, "deleted_records": deleted_records, "errors": errors}
            )
        return jsonify({"ok": True, "deleted_records": deleted_records})
    return redirect(
        url_for(
            "admin.admin_dashboard",
            message=(
                f"Deleted {name}."
                if not errors
                else f"Deleted {name} with issues: {'; '.join(errors)}"
            ),
            success=1 if deleted_records else 0,
        )
    )


@bp.post("/admin/files/delete_bulk")
def admin_delete_files_bulk():
    # Expect JSON body: { names: [file_name, ...] }
    try:
        payload = request.get_json(silent=True) or {}
        names = payload.get("names") or []
        names = [str(n).strip() for n in names if isinstance(n, str) and n.strip()]
    except Exception:
        names = []
    if not names:
        return jsonify({"ok": False, "error": "No names provided"}), 400
    from .utils.pb_utils import pb_depreciated_folder as _pb_depr_folder

    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    dest_root = _pb_depr_folder() / ts
    try:
        dest_root.mkdir(parents=True, exist_ok=True)
    except Exception:
        pass
    deleted_names = 0
    errors: list[dict] = []
    with get_session() as s:
        for name in names:
            try:
                recs: list[PBFile] = (
                    s.query(PBFile)
                    .filter(
                        PBFile.file_name == name, PBFile.is_current == True
                    )  # noqa: E712
                    .all()
                )
            except Exception as e:
                current_app.logger.exception("Bulk delete query failed for %s", name)
                errors.append(
                    {"name": name, "error": f"DB error while locating file: {e}"}
                )
                continue
            if not recs:
                errors.append({"name": name, "error": "Not found or not current"})
                continue
            name_had_success = False
            for rec in recs:
                archived = None
                try:
                    if rec.path:
                        src = Path(rec.path)
                        if is_safe_regular_file(src, _pb_folder()):
                            dest = dest_root / Path(rec.path).name
                            try:
                                if dest.exists():
                                    dest.unlink()
                            except Exception:
                                pass
                            shutil.move(str(src), str(dest))
                            archived = str(dest)
                except Exception as e:
                    current_app.logger.exception(
                        "Archival failed during bulk delete for %s (id=%s)",
                        name,
                        getattr(rec, "id", "?"),
                    )
                    errors.append({"name": name, "error": f"Failed to archive: {e}"})
                # Update DB regardless of whether file existed on disk
                try:
                    rec.is_current = False
                    if archived:
                        rec.path = archived
                    name_had_success = True
                except Exception as e:
                    errors.append({"name": name, "error": f"Failed to update DB: {e}"})
                # Deactivate comments for each record being deleted
                try:
                    s.query(PBComment).filter(PBComment.file_id == rec.id).update(
                        {PBComment.is_active: False}, synchronize_session=False
                    )
                except Exception:
                    pass
            if name_had_success:
                deleted_names += 1
    try:
        pb_service.invalidate_caches()
    except Exception:
        pass
    # Trigger rebuild of all_pb_files.zip in background if the set changed
    try:
        export_service.trigger_build_if_changed_background()
    except Exception:
        pass
    return jsonify({"ok": True, "deleted": deleted_names, "errors": errors})


@bp.post("/admin/files/replace")
def admin_replace_file():
    """Replace an existing file with a new upload from tmp directory"""
    existing_name = (request.form.get("existing_name") or "").strip()
    new_name = (request.form.get("new_name") or "").strip()
    confirm = (request.form.get("confirm") or "").strip() in {"1", "true", "True"}

    if not existing_name or not new_name:
        abort(400)
    if (
        "/" in existing_name
        or ".." in existing_name
        or not existing_name.endswith(".pb")
    ):
        abort(400)
    if "/" in new_name or ".." in new_name or not new_name.endswith(".pb"):
        abort(400)

    logger = current_app.logger

    # Check if existing file exists in database
    with get_session() as s:
        existing_rec = (
            s.query(PBFile)
            .filter(
                PBFile.file_name == existing_name, PBFile.is_current == True
            )  # noqa: E712
            .one_or_none()
        )
        if not existing_rec:
            if request.headers.get("X-Requested-With") == "fetch":
                return (
                    jsonify(
                        {"ok": False, "error": "Original file not found or not current"}
                    ),
                    404,
                )
            return redirect(
                url_for(
                    "admin.admin_dashboard",
                    message="Original file not found.",
                    success=0,
                )
            )

    # Check if new file exists in tmp
    tmp_path = _tmp_upload_dir() / new_name
    if not is_safe_regular_file(tmp_path, _tmp_upload_dir()):
        if request.headers.get("X-Requested-With") == "fetch":
            return (
                jsonify({"ok": False, "error": "Replacement file not found in tmp"}),
                404,
            )
        return redirect(
            url_for(
                "admin.upload_tiles",
                message="Replacement file not found in tmp.",
                success=0,
            )
        )

    # Parse replacement file first
    try:
        tile_preview = _parse_pb_to_tile(tmp_path)
    except Exception as e:
        logger.exception("Failed to parse replacement PB file: %s", new_name)
        if request.headers.get("X-Requested-With") == "fetch":
            return jsonify({"ok": False, "error": f"Parse error: {e}"}), 400
        return redirect(
            url_for(
                "admin.upload_tiles",
                message=f"Failed to parse {new_name}: {e}",
                success=0,
            )
        )

    with get_session() as s:
        # Check if another current file has same webpage_name (excluding the one being replaced)
        conflicts = []
        webpage_val = (tile_preview.get("webpage_name") or "").strip()
        if webpage_val:
            webpage_conflict = (
                s.query(PBFile.id)
                .filter(
                    PBFile.webpage_name == webpage_val,
                    PBFile.is_current == True,
                    PBFile.id != existing_rec.id,
                )  # noqa: E712
                .first()
            )
            if webpage_conflict:
                conflicts.append(f"webpage_name '{webpage_val}'")

    if conflicts and not confirm:
        if request.headers.get("X-Requested-With") == "fetch":
            return (
                jsonify(
                    {
                        "ok": False,
                        "requires_confirm": True,
                        "conflicts": conflicts,
                        "message": f"Replacement would conflict with existing records: {', '.join(conflicts)}. Confirm to proceed.",
                    }
                ),
                409,
            )
        return redirect(
            url_for(
                "admin.upload_tiles",
                message=f"Replacement conflicts with: {', '.join(conflicts)}. Use force replace if intended.",
                success=0,
            )
        )

    # Archive the existing file
    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    archived_to = None

    try:
        if existing_rec.path:
            src_path = Path(existing_rec.path)
            if is_safe_regular_file(src_path, _pb_folder()):
                archive_root = _pb_depr_folder()
                dest_folder = archive_root / f"replaced_{ts}"
                dest_folder.mkdir(parents=True, exist_ok=True)
                archived_to = dest_folder / existing_name

                if archived_to.exists():
                    archived_to.unlink()
                shutil.move(str(src_path), str(archived_to))
                logger.info(
                    "Archived replaced file %s to %s", existing_name, archived_to
                )
            else:
                logger.warning("Original file missing on disk: %s", src_path)
    except Exception as e:
        logger.exception("Failed to archive original file: %s", e)
        if request.headers.get("X-Requested-With") == "fetch":
            return (
                jsonify({"ok": False, "error": f"Failed to archive original: {e}"}),
                500,
            )
        return redirect(
            url_for(
                "admin.upload_tiles",
                message=f"Failed to archive original: {e}",
                success=0,
            )
        )

    # Move new file to destination (keep original filename or use new one)
    dest_dir = _pb_folder()
    dest_dir.mkdir(parents=True, exist_ok=True)
    target = dest_dir / existing_name  # Keep original filename

    try:
        if target.exists() and target.is_symlink():
            raise ValueError("Unsafe destination path")
        if target.exists():
            target.unlink()
        shutil.move(str(tmp_path), str(target))
        logger.info("Moved replacement file %s to %s", new_name, target)
    except Exception as e:
        logger.exception("Failed to move replacement file")
        if request.headers.get("X-Requested-With") == "fetch":
            return (
                jsonify({"ok": False, "error": f"Failed to move replacement: {e}"}),
                500,
            )
        return redirect(
            url_for(
                "admin.upload_tiles",
                message=f"Failed to move replacement: {e}",
                success=0,
            )
        )

    # Update database record with new data
    tile = tile_preview
    stat = target.stat()
    file_mtime = datetime.utcfromtimestamp(stat.st_mtime)
    # Compute group_key for the new record (for grouping/display); identity is by webpage_name
    group_key = _build_group_key(
        tile.get("country") or "",
        tile.get("unit") or "",
        tile.get("instance") or "",
        tile.get("subunit") or "",
    )

    with get_session() as s:
        # Mark old record as not current and update its path to archived location
        existing_rec.is_current = False
        if archived_to:
            existing_rec.path = str(archived_to)

        now = datetime.utcnow()
        first_ingested_at = (
            existing_rec.first_ingested_at or existing_rec.ingested_at or now
        )

        # Create new record with updated data
        new_rec = PBFile(
            file_name=existing_name,  # Keep original filename
            path=str(target),
            country=tile.get("country"),
            unit=tile.get("unit"),
            instance=tile.get("instance"),
            subunit=tile.get("subunit"),
            webpage_name=tile.get("webpage_name"),
            year=tile.get("year_raw"),
            description=tile.get("description"),
            currency=tile.get("currency"),
            num_votes=int(tile.get("num_votes_raw") or 0),
            num_projects=int(tile.get("num_projects_raw") or 0),
            num_selected_projects=(
                int(tile.get("num_selected_projects_raw"))
                if tile.get("num_selected_projects_raw") is not None
                else None
            ),
            budget=tile.get("budget_raw"),
            vote_type=tile.get("vote_type"),
            vote_length=tile.get("vote_length_raw"),
            fully_funded=bool(tile.get("fully_funded") or False),
            experimental=bool(tile.get("experimental") or False),
            rule_raw=tile.get("rule_raw"),
            edition=tile.get("edition"),
            language=tile.get("language"),
            quality=float(tile.get("quality") or 0.0),
            has_geo=bool(tile.get("has_geo") or False),
            has_category=bool(tile.get("has_category") or False),
            has_beneficiaries=bool(tile.get("has_beneficiaries") or False),
            min_length=tile.get("min_length"),
            max_length=tile.get("max_length"),
            min_sum_points=tile.get("min_sum_points"),
            max_sum_points=tile.get("max_sum_points"),
            max_sum_cost=tile.get("max_sum_cost"),
            max_sum_cost_per_category=tile.get("max_sum_cost_per_category"),
            max_total_cost=tile.get("max_total_cost"),
            file_mtime=file_mtime,
            ingested_at=now,
            first_ingested_at=first_ingested_at,
            is_first_addition=False,
            is_current=True,
            supersedes_id=existing_rec.id,
            group_key=group_key or "",
            search_text_norm=pb_service.build_pbfile_search_text_norm(
                existing_name,
                tile.get("webpage_name"),
                tile.get("description"),
                tile.get("country"),
                tile.get("unit"),
                tile.get("instance"),
                tile.get("subunit"),
            ),
        )
        s.add(new_rec)
        s.flush()

        # Insert comments for the replacement record (active)
        try:
            comments = tile.get("comments") or []
            for idx_c, text in enumerate(comments, start=1):
                if not text:
                    continue
                s.add(
                    PBComment(
                        file_id=new_rec.id, idx=idx_c, text=str(text), is_active=True
                    )
                )
        except Exception:
            pass

        # Insert categories/beneficiaries for the replacement record (active)
        try:
            cat_counts = tile.get("categories_counts") or {}
            cat_disp = tile.get("categories_display") or {}
            for norm, cnt in cat_counts.items():
                norm_str = str(norm).strip().lower()
                if not norm_str:
                    continue
                display = cat_disp.get(norm_str, norm_str)
                s.add(
                    PBCategory(
                        file_id=new_rec.id,
                        value=str(display),
                        norm=norm_str,
                        count_in_file=int(cnt or 1),
                        is_active=True,
                    )
                )
            beneficiaries_counts = tile.get("beneficiaries_counts") or {}
            beneficiaries_display = tile.get("beneficiaries_display") or {}
            for norm, cnt in beneficiaries_counts.items():
                norm_str = str(norm).strip().lower()
                if not norm_str:
                    continue
                display = beneficiaries_display.get(norm_str, norm_str)
                s.add(
                    PBBeneficiary(
                        file_id=new_rec.id,
                        value=str(display),
                        norm=norm_str,
                        count_in_file=int(cnt or 1),
                        is_active=True,
                    )
                )
        except Exception:
            pass

        # Deactivate comments for the old record
        try:
            s.query(PBComment).filter(PBComment.file_id == existing_rec.id).update(
                {PBComment.is_active: False}, synchronize_session=False
            )
        except Exception:
            pass
        # Deactivate categories/beneficiaries for the old record
        try:
            s.query(PBCategory).filter(PBCategory.file_id == existing_rec.id).update(
                {PBCategory.is_active: False}, synchronize_session=False
            )
        except Exception:
            pass
        try:
            s.query(PBBeneficiary).filter(
                PBBeneficiary.file_id == existing_rec.id
            ).update(
                {PBBeneficiary.is_active: False}, synchronize_session=False
            )
        except Exception:
            pass

    try:
        pb_service.invalidate_caches()
    except Exception:
        pass
    # Trigger rebuild of all_pb_files.zip in background if the set changed
    try:
        export_service.trigger_build_if_changed_background()
    except Exception:
        pass

    log_security_event(
        logger,
        "admin_file_replaced",
        existing_name=existing_name,
        new_name=new_name,
        admin_user_id=session.get("admin_user_id"),
        remote_addr=get_remote_address(),
    )

    if request.headers.get("X-Requested-With") == "fetch":
        return jsonify(
            {"ok": True, "message": f"Replaced {existing_name} with {new_name}"}
        )
    return redirect(
        url_for(
            "admin.admin_dashboard",
            message=f"Successfully replaced {existing_name}",
            success=1,
        )
    )


@bp.get("/admin/files/history/<path:name>")
def admin_file_history(name: str):
    """Show version history for a file"""
    if not name or "/" in name or ".." in name or not name.endswith(".pb"):
        abort(400)

    with get_session() as s:
        # Get all versions of this file (by name or supersession chain)
        current_rec = (
            s.query(PBFile)
            .filter(PBFile.file_name == name, PBFile.is_current == True)  # noqa: E712
            .one_or_none()
        )

        if not current_rec:
            abort(404)

        # Build version chain backwards from current
        versions = [current_rec]
        next_id = current_rec.supersedes_id

        while next_id:
            prev_rec = s.query(PBFile).filter(PBFile.id == next_id).one_or_none()
            if prev_rec:
                versions.append(prev_rec)
                next_id = prev_rec.supersedes_id
            else:
                break

        # Convert to plain dicts
        history = []
        for i, rec in enumerate(versions):
            history.append(
                {
                    "version": len(versions) - i,  # Latest = highest number
                    "id": rec.id,
                    "file_name": rec.file_name,
                    "path": rec.path,
                    "is_current": rec.is_current,
                    "ingested_at": rec.ingested_at,
                    "file_mtime": rec.file_mtime,
                    "country": rec.country,
                    "unit": rec.unit,
                    "year": rec.year,
                    "num_votes": rec.num_votes,
                    "num_projects": rec.num_projects,
                    "quality": rec.quality,
                    "supersedes_id": rec.supersedes_id,
                }
            )

    return render_template(
        "admin/file_history.html", file_name=name, history=history, count=len(history)
    )


@bp.get("/admin/deleted/download/<int:file_id>")
def admin_download_deleted_file(file_id: int):
    """Download a deleted/archived file by its database ID"""
    with get_session() as s:
        rec = (
            s.query(PBFile)
            .filter(PBFile.id == file_id, PBFile.is_current == False)  # noqa: E712
            .one_or_none()
        )

        if not rec:
            abort(404)

        if not rec.path:
            abort(404)

        file_path = Path(rec.path)
        if not is_safe_regular_file(file_path, _pb_depr_folder()):
            abort(404)

        # Use the original filename for download
        download_name = rec.file_name or file_path.name

        return send_file(
            file_path,
            as_attachment=True,
            download_name=download_name,
            mimetype="application/octet-stream",
        )


@bp.post("/admin/deleted/delete/<int:file_id>")
def admin_delete_deleted_file(file_id: int):
    """Permanently remove an archived (non-current) file from disk.

    Does NOT remove the database record; only deletes the on-disk archived file.
    """
    # Only allow action on non-current (deleted/archived) files
    with get_session() as s:
        rec = (
            s.query(PBFile)
            .filter(PBFile.id == file_id, PBFile.is_current == False)  # noqa: E712
            .one_or_none()
        )
        if not rec:
            if request.headers.get("X-Requested-With") == "fetch":
                return jsonify({"ok": False, "error": "Not found"}), 404
            abort(404)

        removed = False
        try:
            if rec.path:
                p = Path(rec.path)
                if is_safe_regular_file(p, _pb_depr_folder()):
                    try:
                        p.unlink()
                        removed = True
                    except Exception:
                        removed = False
        except Exception:
            removed = False

    try:
        pb_service.invalidate_caches()
    except Exception:
        pass

    if request.headers.get("X-Requested-With") == "fetch":
        return jsonify({"ok": True, "removed": removed})
    return redirect(
        url_for(
            "admin.admin_deleted",
            message=("File removed from disk" if removed else "File not found on disk"),
            success=1 if removed else 0,
        )
    )


# ----------------------- Export all PB files (ZIP) ---------------------------


def _cache_dir() -> Path:
    """Return the workspace cache directory used for exports, creating it if needed."""
    d = Path(__file__).resolve().parents[1] / "cache"
    d.mkdir(parents=True, exist_ok=True)
    return d


@bp.get("/admin/export")
def admin_export_index():
    """Render the export page with a form to generate a ZIP of all pb_files."""
    # Provide a suggested default name
    default_name = "all_pb_files.zip"
    show_all = request.args.get("all") in {"1", "true", "True"}
    export_limit = _admin_list_limit("ADMIN_EXPORT_LIMIT", default=100, maximum=1000)
    cache = _cache_dir()
    # Find all zips under cache/ (search recursively) and compute metadata
    latest_path: Optional[Path] = None
    zips: list[dict] = []
    total_zips = 0
    for p in cache.rglob("*.zip"):
        try:
            if not p.is_file():
                continue
            total_zips += 1
            stat = p.stat()
            # Track latest by mtime
            if latest_path is None or stat.st_mtime > latest_path.stat().st_mtime:
                latest_path = p

            # relpath within cache
            try:
                rel = p.relative_to(cache)
            except Exception:
                rel = Path(p.name)

            # Parse timestamp from first path part if pattern like 20241015T143022Z
            ts_str = None
            try:
                parts = list(rel.parts)
                for part in parts:
                    if re.match(r"^\d{8}T\d{6}Z$", part or ""):
                        ts_str = part
                        break
            except Exception:
                ts_str = None
            zipped_at: Optional[datetime] = None
            if ts_str:
                try:
                    zipped_at = datetime.strptime(ts_str, "%Y%m%dT%H%M%SZ")
                except Exception:
                    zipped_at = None
            # fallback to file mtime
            if zipped_at is None:
                try:
                    zipped_at = datetime.utcfromtimestamp(stat.st_mtime)
                except Exception:
                    zipped_at = None

            zips.append(
                {
                    "name": p.name,
                    "relpath": str(rel).replace("\\", "/"),
                    "zipped_at": zipped_at,  # datetime | None
                    "file_count": None,  # kept for template compatibility; avoids opening every ZIP
                    "size_bytes": stat.st_size,
                }
            )
        except Exception:
            continue

    # Sort zips by zipped_at/mtime desc
    def _zip_sort_key(item: dict):
        dt = item.get("zipped_at")
        return dt or datetime.min

    zips.sort(key=_zip_sort_key, reverse=True)
    if not show_all:
        zips = zips[:export_limit]

    latest_rel = None
    latest_name = None
    if latest_path:
        try:
            latest_rel = str(latest_path.relative_to(cache)).replace("\\", "/")
            latest_name = latest_path.name
        except Exception:
            latest_rel = latest_path.name
            latest_name = latest_path.name

    return render_template(
        "admin/export_all.html",
        default_name=default_name,
        latest_rel=latest_rel,
        latest_name=latest_name,
        export_zips=zips,
        export_count=total_zips,
        showing_count=len(zips),
        export_limit=export_limit,
        show_all_exports=show_all,
    )


@bp.post("/admin/export")
def admin_export_create():
    """Create a ZIP file containing all files from pb_files directory.

    Accepts form or JSON with optional 'name' (must end with .zip). If missing,
    uses 'all_pb_files.zip'. Saves into cache/<timestamp>/ and returns a link to download.
    Only a timestamped file is created (no root-level duplicate in cache/).
    """
    # Determine desired zip name
    name = None
    if request.is_json:
        payload = request.get_json(silent=True) or {}
        name = (payload.get("name") or "").strip()
    else:
        name = (request.form.get("name") or "").strip()

    if not name:
        name = "all_pb_files.zip"

    # sanitize and validate
    name = secure_filename(name)
    if not name.lower().endswith(".zip"):
        name = f"{name}.zip"
    if not name or "/" in name or ".." in name:
        return (
            jsonify({"ok": False, "error": "Invalid zip name"})
            if request.is_json
            else redirect(
                url_for(
                    "admin.admin_export_index",
                    message="Invalid zip name.",
                    success=0,
                )
            )
        )

    pb_dir = _pb_folder()
    if not pb_dir.exists() or not pb_dir.is_dir():
        err = "pb_files folder not found"
        if request.is_json:
            return jsonify({"ok": False, "error": err}), 404
        return redirect(url_for("admin.admin_export_index", message=err, success=0))

    # Gather all .pb files in pb_files
    files: list[Path] = [p for p in sorted(pb_dir.glob("*.pb")) if p.is_file()]
    if not files:
        err = "No .pb files found in pb_files"
        if request.is_json:
            return jsonify({"ok": False, "error": err}), 404
        return redirect(url_for("admin.admin_export_index", message=err, success=0))

    # create timestamped subdir so multiple exports are preserved
    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    out_dir = _cache_dir() / ts
    out_dir.mkdir(parents=True, exist_ok=True)
    out_zip = out_dir / name

    try:
        with zipfile.ZipFile(out_zip, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            for p in files:
                zf.write(p, arcname=p.name)
            # Embed permanent link file at creation time so serving is instant
            try:
                snapshot_id = create_snapshot_for_cache_file(download_name=out_zip.name)
                base_url = request.host_url.rstrip("/")
                from .services.snapshot_service import create_link_text_file as _mk

                link_txt = _mk(
                    snapshot_id,
                    out_zip.name,
                    base_url,
                    file_count=len(files),
                )
                zf.writestr("_PERMANENT_DOWNLOAD_LINK.txt", link_txt.encode("utf-8"))
            except Exception:
                pass
    except Exception as e:
        current_app.logger.exception("Failed to create export zip")
        if request.is_json:
            return jsonify({"ok": False, "error": f"Failed to zip: {e}"}), 500
        return redirect(
            url_for(
                "admin.admin_export_index",
                message=f"Failed to zip: {e}",
                success=0,
            )
        )

    # Success: return JSON with download URL or redirect with message
    # download relpath relative to cache: <ts>/<name>
    relpath = f"{ts}/{name}"
    dl_url = url_for("admin.admin_export_download", relpath=relpath)
    if request.is_json:
        return jsonify({"ok": True, "file": name, "url": dl_url})
    return redirect(
        url_for(
            "admin.admin_export_index",
            message=f"ZIP created: {name}",
            success=1,
            relpath=relpath,
        )
    )


@bp.get("/admin/export/download/<path:relpath>")
def admin_export_download(relpath: str):
    """Serve a previously created zip from cache/ by relative path (e.g. <ts>/name.zip)."""
    if not relpath or ".." in relpath:
        abort(400)
    cache = _cache_dir()
    target = (cache / relpath).resolve()
    # Ensure the resolved target is inside cache dir
    try:
        if not str(target).startswith(str(cache.resolve())):
            abort(400)
    except Exception:
        abort(400)

    if not target.exists() or not target.is_file() or target.is_symlink() or not target.name.endswith(".zip"):
        abort(404)

    # If the ZIP already contains the permanent link, serve as-is and set headers
    try:
        import re
        import zipfile

        with zipfile.ZipFile(target, "r") as zf:
            if "_PERMANENT_DOWNLOAD_LINK.txt" in zf.namelist():
                try:
                    txt = zf.read("_PERMANENT_DOWNLOAD_LINK.txt").decode(
                        "utf-8", "ignore"
                    )
                except Exception:
                    txt = ""
                m = re.search(r"/download/snapshot/([0-9a-f]{16})", txt)
                snapshot_id = m.group(1) if m else None
                response = send_file(
                    target,
                    as_attachment=True,
                    download_name=target.name,
                )
                if snapshot_id:
                    response.headers["X-Download-Snapshot-ID"] = snapshot_id
                    response.headers["X-Download-Snapshot-URL"] = url_for(
                        "main.download_snapshot",
                        snapshot_id=snapshot_id,
                        _external=True,
                    )
                return response
    except Exception:
        pass

    # Legacy export without link: create snapshot and inject on the fly (rare)
    try:
        with get_session() as s:
            current_files = s.query(PBFile).filter(PBFile.is_current == True).all()
            file_pairs = []
            for pb_file in current_files:
                file_path = Path(pb_file.path)
                if file_path.exists():
                    file_pairs.append((pb_file.file_name, file_path))
        if file_pairs:
            snapshot_id = create_download_snapshot(
                file_pairs=file_pairs,
                download_name=target.name,
            )
            base_url = request.host_url.rstrip("/")
            memory_file = add_link_to_existing_zip(
                target, snapshot_id, target.name, base_url
            )
            response = send_file(
                memory_file,
                as_attachment=True,
                download_name=target.name,
                mimetype="application/zip",
            )
            response.headers["X-Download-Snapshot-ID"] = snapshot_id
            response.headers["X-Download-Snapshot-URL"] = url_for(
                "main.download_snapshot", snapshot_id=snapshot_id, _external=True
            )
            return response
    except Exception:
        pass

    return send_file(target, as_attachment=True, download_name=target.name)


@bp.post("/admin/export/create-snapshot")
def admin_export_create_snapshot():
    """Create a snapshot link for an existing cache file.

    Accepts JSON with 'relpath' (cache relative path) and 'download_name'.
    Returns snapshot_id and snapshot_url.
    """
    if not request.is_json:
        return jsonify({"ok": False, "error": "JSON required"}), 400

    data = request.get_json()
    relpath = (data.get("relpath") or "").strip()
    download_name = (data.get("download_name") or "").strip()

    if not relpath or ".." in relpath:
        return jsonify({"ok": False, "error": "Invalid relpath"}), 400

    if not download_name:
        # Extract filename from relpath
        download_name = Path(relpath).name

    try:
        # Create snapshot for the existing cache file
        snapshot_id = create_snapshot_for_cache_file(download_name=download_name)

        # Generate the snapshot URL
        snapshot_url = url_for(
            "main.download_snapshot", snapshot_id=snapshot_id, _external=True
        )

        return jsonify(
            {
                "ok": True,
                "snapshot_id": snapshot_id,
                "snapshot_url": snapshot_url,
                "message": "Snapshot link created successfully",
            }
        )

    except FileNotFoundError as e:
        return jsonify({"ok": False, "error": f"Cache file not found: {e}"}), 404
    except Exception as e:
        current_app.logger.exception("Failed to create snapshot for cache file")
        return jsonify({"ok": False, "error": f"Failed to create snapshot: {e}"}), 500


@bp.post("/admin/export/delete")
def admin_export_delete():
    """Delete a previously created zip from cache/ by relative path.

    Accepts form or JSON with 'relpath'. Returns JSON if requested; otherwise redirects back.
    """
    # Extract relpath
    if request.is_json:
        payload = request.get_json(silent=True) or {}
        relpath = (payload.get("relpath") or "").strip()
    else:
        relpath = (request.form.get("relpath") or "").strip()

    if not relpath or ".." in relpath:
        if request.is_json:
            return jsonify({"ok": False, "error": "Invalid path"}), 400
        return redirect(
            url_for(
                "admin.admin_export_index",
                message="Invalid path",
                success=0,
            )
        )

    cache = _cache_dir()
    try:
        target = (cache / relpath).resolve()
    except Exception:
        target = cache / relpath

    # Ensure inside cache and is a .zip
    try:
        if not str(target).startswith(str(cache.resolve())):
            raise ValueError("Path escapes cache")
    except Exception:
        if request.is_json:
            return jsonify({"ok": False, "error": "Invalid path"}), 400
        return redirect(
            url_for(
                "admin.admin_export_index",
                message="Invalid path",
                success=0,
            )
        )

    if (
        (not target.exists())
        or (not target.is_file())
        or target.is_symlink()
        or (not target.name.endswith(".zip"))
    ):
        if request.is_json:
            return jsonify({"ok": False, "error": "Not found"}), 404
        return redirect(
            url_for(
                "admin.admin_export_index",
                message="ZIP not found",
                success=0,
            )
        )

    # Try to delete the zip and its parent folder if empty
    try:
        parent_dir = target.parent
        try:
            target.unlink()
        except Exception:
            # Attempt to make writable then unlink
            try:
                os.chmod(target, 0o600)
                target.unlink()
            except Exception:
                raise
        # Cleanup parent dir if it's within cache and empty
        try:
            if parent_dir != cache and parent_dir.exists():
                # Only remove if inside cache and not the cache root
                if str(parent_dir.resolve()).startswith(str(cache.resolve())):
                    # Remove dir if empty
                    try:
                        parent_dir.rmdir()
                    except Exception:
                        pass
        except Exception:
            pass
        if request.is_json:
            return jsonify({"ok": True, "deleted": True})
        return redirect(
            url_for(
                "admin.admin_export_index",
                message="ZIP deleted",
                success=1,
            )
        )
    except Exception as e:
        if request.is_json:
            return jsonify({"ok": False, "error": str(e)}), 500
        return redirect(
            url_for(
                "admin.admin_export_index",
                message=f"Failed to delete: {e}",
                success=0,
            )
        )
