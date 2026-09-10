import io
import json
import mimetypes
import os
import re
import subprocess
import tempfile
import threading
import uuid
import zipfile
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from xml.sax.saxutils import escape as _xml_escape

import sentry_sdk
from flask import (
    Blueprint,
    Response,
    abort,
    current_app,
    jsonify,
    redirect,
    render_template,
    request,
    send_file,
    session,
    url_for,
)
from werkzeug.exceptions import RequestEntityTooLarge
from werkzeug.utils import secure_filename

import numpy as np
from sklearn.manifold import MDS

try:
    from PIL import Image, ImageDraw, ImageFont
except Exception:  # pragma: no cover
    Image = ImageDraw = ImageFont = None

from .__init__ import limiter
from .db import get_session
from .models import (
    CheckerValidationCache,
    NewsletterSubscriber,
    NewsletterTemplate,
    PBFile,
    PBRuleComparison,
    PBRuleComparisonJob,
    UploadMailLog,
)
from .routes_admin import _format_preview_tile  # reuse tile formatting
from .routes_admin import _load_upload_settings  # reuse limits
from .services.pb_service import (
    aggregate_categories_cached as _aggregate_categories_cached,
    aggregate_beneficiaries_cached as _aggregate_beneficiaries_cached,
    aggregate_comments_cached as _aggregate_comments_cached,
    aggregate_rules_cached as _aggregate_rules_cached,
    aggregate_statistics_cached as _aggregate_statistics_cached,
    get_all_current_file_paths,
    get_filter_availability as _get_filter_availability,
    get_current_file_path,
    get_filter_options as _get_filter_options,
    get_filtered_file_paths as _get_filtered_file_paths,
    get_tiles_cached as _get_tiles_cached,
    search_tiles as _search_tiles,
)
from .services.snapshot_service import (
    add_link_to_existing_zip as _add_link_to_existing_zip,
    create_snapshot_context as _create_snapshot_context,
    create_download_with_link as _create_download_with_link,
    normalize_filter_context as _normalize_filter_context,
    serve_snapshot_download as _serve_snapshot_download,
)
from .services.blog_service import (
    blog_sitemap_entries as _blog_sitemap_entries,
    current_blog_social_image_version as _current_blog_social_image_version,
    get_blog_post as _get_blog_post,
    list_blog_posts as _list_blog_posts,
    list_blog_tags as _list_blog_tags,
    _render_markdown as _render_markdown,
)
from .services.newsletter_service import (
    build_plain_text as _newsletter_plain_text,
    send_confirmation_email as _send_confirmation_email,
    send_new_subscriber_notification as _send_new_subscriber_notification,
    send_unsubscribe_feedback_notification as _send_unsubscribe_feedback_notification,
    send_upload_notification_email as _send_upload_notification_email,
    send_welcome_email as _send_welcome_email,
)
from .services.visualization_service import get_or_compute_visualization_data
from .services.rule_comparison_service import (
    RULE_ENGINE_VERSION,
    get_or_compute_rule_comparison,
    normalize_rule_id,
    recorded_rule_comparison_blocker,
    supported_rule_catalog,
)
from .services.rule_comparison_queue import (
    enqueue_rule_comparison,
    find_rule_comparison_job,
    job_payload,
    queue_capacity_message,
)
from .utils.file_helpers import is_safe_filename as _is_safe_filename
from .utils.filename_normalization import normalize_storage_filename
from .utils.formatting import format_int as _format_int
from .utils.load_pb_file import parse_pb_file_preview, parse_pb_lines
from .utils.pb_utils import parse_comments_from_meta as _parse_comments_from_meta
from .utils.pb_utils import pb_depreciated_folder as _pb_depreciated_folder
from .utils.pb_utils import pb_folder as _pb_folder
from .utils.pb_utils import parse_pb_to_tile as _parse_pb_to_tile
from .utils.security import log_security_event as _log_security_event
from .utils.newsletter_security import (
    validate_newsletter_form as _validate_newsletter_form,
    validate_turnstile as _validate_turnstile,
)
from .utils.webpage_name_batch import (
    BatchFileWebpageInfo,
    collisions_to_payload as _collisions_to_payload,
    find_webpage_name_collisions as _find_webpage_name_collisions,
    format_webpage_name_collision_message as _format_webpage_name_collision_message,
)
from .utils.upload_security import (
    cleanup_stale_subdirectories as _cleanup_stale_subdirs,
    detect_formula_injection_cells as _detect_formula_cells,
    inspect_uploaded_file as _inspect_uploaded_file,
    is_allowed_extension as _is_allowed_ext,
    is_safe_regular_file as _is_safe_regular_file,
    public_waiting_room_base_dir as _public_waiting_room_base_dir,
    public_tmp_dir as _public_tmp_dir,
    validate_email_address as _validate_email_address,
)
from .utils.validation import (
    checker_public_explanation,
    checker_public_label,
    checker_public_status,
    count_issues,
    format_validation_summary,
    get_checker_version as _get_checker_version,
    normalize_issue_groups,
    validate_pb_file,
)

# Simple in-memory registry for zip jobs; zip files and progress json live on disk
_ZIP_JOBS: Dict[str, Dict[str, Any]] = {}
_ZIP_JOBS_LOCK = threading.Lock()

NEWSLETTER_TEMPLATE_DEFAULTS = {
    "header": {
        "subject": "Email header",
        "body_markdown": "",
    },
    "footer": {
        "subject": "Email footer",
        "body_markdown": (
            "You received this email because you signed up for the Pabulib newsletter.\n\n"
            "If you have any questions, you can reply to this email anytime.\n\n"
            "© Pabulib 2026"
        ),
    },
    "confirm": {
        "subject": "Confirm your email address for Pabulib",
        "body_markdown": (
            "Thanks for signing up for Pabulib updates. Please confirm your email address \u2014 it only takes one click.\n\n"
            "[Confirm newsletter signup]({{ confirm_url }})\n\n"
            "We will not send you newsletter updates until your address is confirmed.\n\n"
            "_If you did not request this, you can safely ignore this email._"
        ),
    },
    "welcome": {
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


def _render_template_text(
    text: str,
    *,
    name: str = "",
    confirm_url: Optional[str] = None,
    file_count: Optional[int] = None,
    file_names: Optional[List[str]] = None,
    extra: Optional[Dict[str, str]] = None,
) -> str:
    rendered = (text or "").replace("{{ name }}", name or "")
    if confirm_url is not None:
        rendered = rendered.replace("{{ confirm_url }}", confirm_url)
    if file_count is not None:
        clean_names = [n for n in (file_names or []) if n]
        file_word = "file" if int(file_count) == 1 else "files"
        file_list = "\n".join(f"- {n}" for n in clean_names) or "-"
        rendered = rendered.replace("{{ file_count }}", str(int(file_count)))
        rendered = rendered.replace("{{ file_word }}", file_word)
        rendered = rendered.replace("{{ file_list }}", file_list)
    for key, value in (extra or {}).items():
        rendered = rendered.replace("{{ " + key + " }}", value)
    return rendered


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


def _record_upload_mail(
    *,
    event: str,
    recipient_email: str,
    subject: str,
    file_names: List[str],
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
    file_names: List[str],
    reason: str,
    recipient_name: str = "",
    admin_user_id: Optional[int] = None,
) -> None:
    clean_names = [n for n in file_names if n]
    if not clean_names:
        return
    display_name = recipient_name or "there"
    with get_session() as s:
        template = _get_newsletter_template(s, event)
        header_template = _get_newsletter_template(s, "header")
        footer_template = _get_newsletter_template(s, "footer")
        subject = _render_template_text(
            template.subject,
            name=display_name,
            file_count=len(clean_names),
            file_names=clean_names,
        )
        body_markdown = _render_template_text(
            template.body_markdown,
            name=display_name,
            file_count=len(clean_names),
            file_names=clean_names,
        )
        header_markdown = _render_template_text(header_template.body_markdown)
        footer_markdown = _render_template_text(footer_template.body_markdown)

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


def _capture_public_submission_sentry(email: str, filenames: List[str]) -> None:
    clean_email = (email or "").strip() or "unknown-email"
    clean_filenames = [name for name in filenames if name]
    file_count = len(clean_filenames)
    if file_count <= 0:
        return
    display_email = (
        clean_email.replace("@", " [at] ").replace(".", " [dot] ")
        if clean_email != "unknown-email"
        else clean_email
    )

    if file_count == 1:
        message = (
            f"Public upload waiting for review: {clean_filenames[0]} "
            f"from {display_email}"
        )
    else:
        message = (
            f"Public upload waiting for review: {file_count} files "
            f"from {display_email}"
        )

    with sentry_sdk.push_scope() as scope:
        scope.set_tag("event_type", "public_submission")
        scope.set_tag("submission_source", "upload_tab")
        scope.set_tag("file_count", str(file_count))
        scope.set_context(
            "public_submission",
            {
                "email": clean_email,
                "email_display": display_email,
                "file_count": file_count,
                "filenames": clean_filenames,
            },
        )
        sentry_sdk.capture_message(message, level="info")





def _zip_jobs_dir() -> Path:
    # Store transient job artifacts in system temp instead of project cache
    d = Path(tempfile.gettempdir()) / "pabulib_zip_jobs"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _write_progress(token: str, data: Dict[str, Any]) -> None:
    try:
        p = _zip_jobs_dir() / f"{token}.json"
        with p.open("w", encoding="utf-8") as f:
            json.dump(data, f)
    except Exception:
        pass


def _read_progress(token: str) -> Optional[Dict[str, Any]]:
    p = _zip_jobs_dir() / f"{token}.json"
    if not p.exists():
        return None
    try:
        with p.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _cleanup_old_jobs(max_age_seconds: int = 60 * 30) -> None:
    # best-effort cleanup of old job artifacts
    try:
        now = datetime.utcnow().timestamp()
        for fp in _zip_jobs_dir().glob("*"):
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


def _build_zip_in_background(
    token: str,
    file_pairs: List[Tuple[str, Path]],
    download_name: str,
    reuse_file_path: Optional[Path] = None,
    file_ids: Optional[List[int]] = None,
    filter_context: Optional[Dict[str, Any]] = None,
) -> None:
    """Create the zip in the background and update progress JSON. If reuse_file_path
    is provided, mark job as done immediately using that existing file."""
    try:
        # Immediate completion when a ready-made zip is available
        if reuse_file_path is not None:
            progress = {
                "token": token,
                "total": len(file_pairs),
                "current": len(file_pairs),
                "percent": 100,
                "status": "ready",
                "current_name": None,
                "done": True,
                "error": None,
                "download_name": download_name,
                "file_ids": file_ids or [],
                "artifact_type": "zip",
                "file_path": str(reuse_file_path),
                "mime_type": "application/zip",
                "filter_context": filter_context or {},
            }
            _write_progress(token, progress)
            with _ZIP_JOBS_LOCK:
                _ZIP_JOBS[token] = {
                    "file_path": str(reuse_file_path),
                    "download_name": download_name,
                    "file_ids": file_ids or [],
                    "artifact_type": "zip",
                    "mime_type": "application/zip",
                    "filter_context": filter_context or {},
                }
            return

        out_zip = _zip_jobs_dir() / f"{token}.zip"
        total = max(1, len(file_pairs))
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
            "file_ids": file_ids or [],
            "artifact_type": "zip",
            "file_path": str(out_zip),
            "mime_type": "application/zip",
            "filter_context": filter_context or {},
        }
        _write_progress(token, progress)

        with zipfile.ZipFile(out_zip, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            for idx, (arcname, path) in enumerate(file_pairs, start=1):
                try:
                    progress.update(
                        {
                            "status": "zipping",
                            "current_name": arcname,
                            "current": idx - 1,
                            "percent": int(((idx - 1) / total) * 100),
                        }
                    )
                    _write_progress(token, progress)
                    # Add file
                    zf.write(path, arcname=arcname)
                    progress.update(
                        {
                            "current": idx,
                            "percent": int((idx / total) * 100),
                        }
                    )
                    _write_progress(token, progress)
                except Exception as e:
                    progress.update(
                        {
                            "status": "error",
                            "error": f"Failed to add {arcname}: {e}",
                        }
                    )
                    _write_progress(token, progress)
        # Mark complete
        progress.update(
            {
                "done": True,
                "status": "ready",
                "percent": 100,
                "artifact_type": "zip",
                "file_path": str(out_zip),
            }
        )
        _write_progress(token, progress)
        with _ZIP_JOBS_LOCK:
            _ZIP_JOBS[token] = {
                "file_path": str(out_zip),
                "download_name": download_name,
                "file_ids": file_ids or [],
                "artifact_type": "zip",
                "mime_type": "application/zip",
                "filter_context": filter_context or {},
            }
    except Exception as e:
        progress = {
            "token": token,
            "total": len(file_pairs),
            "current": 0,
            "percent": 0,
            "status": "error",
            "current_name": None,
            "done": False,
            "error": f"Zip error: {e}",
            "download_name": download_name,
            "file_ids": file_ids or [],
            "artifact_type": "zip",
            "filter_context": filter_context or {},
        }
        _write_progress(token, progress)


def _wants_permanent_link() -> bool:
    """Return whether this request should use the permanent-link download flow."""
    raw_value = (
        request.form.get("skip_permanent_link")
        or request.args.get("skip_permanent_link")
        or ""
    )
    return str(raw_value).strip().lower() not in {"1", "true", "yes", "on"}


def _zip_has_permanent_link(zip_path: Path) -> bool:
    """Check whether a ZIP already contains the embedded permanent-link file."""
    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            return "_PERMANENT_DOWNLOAD_LINK.txt" in zf.namelist()
    except Exception:
        return False


def _snapshot_external_url(snapshot_id: str, context_id: Optional[str] = None) -> str:
    return url_for(
        "main.download_snapshot",
        snapshot_id=snapshot_id,
        context=context_id,
        _external=True,
    )


def _parse_filter_context(source) -> Dict[str, Any]:
    raw_filters = {
        "search": source.get("search"),
        "country": source.get("country"),
        "city": source.get("city"),
        "year": source.get("year"),
        "votes_min": source.get("votes_min", type=int),
        "votes_max": source.get("votes_max", type=int),
        "projects_min": source.get("projects_min", type=int),
        "projects_max": source.get("projects_max", type=int),
        "len_min": source.get("len_min", type=float),
        "len_max": source.get("len_max", type=float),
        "type": source.get("type"),
        "rule": source.get("rule"),
        "exclude_fully": source.get("exclude_fully") == "true",
        "exclude_experimental": source.get("exclude_experimental") == "true",
        "require_geo": source.get("require_geo") == "true",
        "require_beneficiaries": (
            source.get("require_beneficiaries") == "true"
            or source.get("require_target") == "true"
        ),
        "require_category": source.get("require_category") == "true",
        "require_new": source.get("require_new") == "true",
    }
    return _normalize_filter_context(raw_filters)


def _has_active_filter_context(filter_context: Dict[str, Any]) -> bool:
    for value in filter_context.values():
        if isinstance(value, bool):
            if value:
                return True
            continue
        if value is not None:
            return True
    return False


bp = Blueprint(
    "main",
    __name__,
    template_folder="templates",
    static_folder="static",
    static_url_path="/static",
)


@bp.before_app_request
def enforce_public_canonical_host():
    """Redirect legacy hosts/protocols to a single public canonical origin."""
    configured = (os.environ.get("PUBLIC_BASE_URL") or "").strip().rstrip("/")
    forwarded_proto = (
        request.headers.get("X-Forwarded-Proto")
        or request.headers.get("X-Forwarded-Scheme")
        or request.scheme
    )
    host = (request.host or "").strip().lower()

    canonical_base = configured
    if not canonical_base and host in {"pabulib.org", "www.pabulib.org"}:
        canonical_base = "https://pabulib.org"

    if not canonical_base:
        return None

    expected = canonical_base.lower()
    current = f"{forwarded_proto.lower()}://{host}"
    if current == expected:
        return None

    query_string = request.query_string.decode("utf-8", "ignore")
    suffix = request.path + (f"?{query_string}" if query_string else "")
    return redirect(f"{canonical_base}{suffix}", code=301)


def _public_base_url() -> str:
    configured = (os.environ.get("PUBLIC_BASE_URL") or "").strip().rstrip("/")
    if configured:
        return configured
    return request.url_root.rstrip("/")


def _wrap_social_text(text: str, max_chars: int, max_lines: int) -> List[str]:
    clean_text = re.sub(r"\s+", " ", (text or "")).strip()
    if not clean_text:
        return []

    words = clean_text.split(" ")
    lines: List[str] = []
    current = ""
    consumed = 0

    for word in words:
        candidate = f"{current} {word}".strip()
        if current and len(candidate) > max_chars:
            lines.append(current)
            current = word
        else:
            current = candidate
        consumed += 1
        if len(lines) >= max_lines:
            break

    if len(lines) < max_lines and current:
        lines.append(current)

    if consumed < len(words) and lines:
        lines[-1] = lines[-1].rstrip(" .,;:") + "..."

    return lines[:max_lines]


def _load_social_font(size: int, *, bold: bool = False):
    if ImageFont is None:
        return None

    font_candidates = [
        str(
            Path(__file__).resolve().parent
            / "static"
            / "fonts"
            / "blog-social"
            / ("DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf")
        ),
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation2/LiberationSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/liberation2/LiberationSans-Regular.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
        "/usr/share/fonts/truetype/noto/NotoSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/noto/NotoSans-Regular.ttf",
    ]
    for font_path in font_candidates:
        if Path(font_path).exists():
            try:
                return ImageFont.truetype(font_path, size=size)
            except Exception:
                continue

    # As a final system-font fallback, ask fontconfig for a usable sans-serif font.
    font_family = "sans:style=Bold" if bold else "sans"
    try:
        resolved_font = (
            subprocess.check_output(
                ["fc-match", "-f", "%{file}\n", font_family],
                text=True,
                stderr=subprocess.DEVNULL,
            )
            .strip()
        )
        if resolved_font and Path(resolved_font).exists():
            return ImageFont.truetype(resolved_font, size=size)
    except Exception:
        pass

    return ImageFont.load_default()


def _blog_social_image_png(
    *,
    title: str,
    summary: str,
    eyebrow: str,
    tags: Optional[List[str]] = None,
) -> bytes:
    if Image is None or ImageDraw is None:
        fallback_path = (
            Path(__file__).resolve().parent / "static" / "images" / "logo-pabulib.png"
        )
        if fallback_path.exists():
            return fallback_path.read_bytes()
        raise RuntimeError("Pillow is required to generate social preview images")

    width = 1200
    height = 630
    image = Image.new("RGB", (width, height), "#071a2f")
    draw = ImageDraw.Draw(image, "RGBA")

    for y in range(height):
        ratio = y / float(height - 1)
        red = int(7 + (20 - 7) * ratio)
        green = int(26 + (97 - 26) * ratio)
        blue = int(47 + (145 - 47) * ratio)
        draw.line([(0, y), (width, y)], fill=(red, green, blue))

    draw.rectangle((0, 0, width, 88), fill=(4, 11, 24, 120))
    draw.rectangle((0, height - 84, width, height), fill=(4, 11, 24, 95))

    draw.ellipse((840, -100, 1270, 330), fill=(34, 197, 94, 42))
    draw.ellipse((820, 320, 1280, 780), fill=(14, 165, 233, 34))
    draw.ellipse((-110, 430, 270, 810), fill=(255, 255, 255, 16))
    draw.polygon(
        [(760, 0), (1200, 0), (1200, 180), (990, 250)],
        fill=(250, 204, 21, 26),
    )
    draw.rounded_rectangle(
        (56, 56, width - 56, height - 56),
        radius=34,
        fill=(255, 255, 255, 12),
        outline=(255, 255, 255, 48),
        width=2,
    )

    eyebrow_font = _load_social_font(24, bold=True)
    title_font = _load_social_font(62, bold=True)
    summary_font = _load_social_font(30)
    brand_font = _load_social_font(32, bold=True)
    footer_font = _load_social_font(24, bold=True)

    title_lines = _wrap_social_text(title, max_chars=30, max_lines=3)
    summary_lines = _wrap_social_text(summary, max_chars=58, max_lines=3)

    accent_x = 98
    draw.rounded_rectangle(
        (accent_x, 116, accent_x + 170, 126),
        radius=5,
        fill=(34, 197, 94, 255),
    )
    draw.text((96, 144), eyebrow.upper(), font=eyebrow_font, fill="#bbf7d0")

    brand_text = "Pabulib"
    brand_bbox = draw.textbbox((0, 0), brand_text, font=brand_font)
    brand_width = brand_bbox[2] - brand_bbox[0]
    brand_x = width - 96 - brand_width
    draw.text((brand_x, 126), brand_text, font=brand_font, fill="#e2e8f0")

    title_y = 204
    for line in title_lines:
        draw.text((96, title_y), line, font=title_font, fill="#ffffff")
        title_y += 72

    summary_y = min(title_y + 20, 432)
    for line in summary_lines:
        draw.text((96, summary_y), line, font=summary_font, fill="#dbeafe")
        summary_y += 40

    footer_label = "Open participatory budgeting datasets"
    draw.text((96, height - 92), footer_label, font=footer_font, fill="#e2e8f0")

    footer_text = "pabulib.org"
    footer_bbox = draw.textbbox((0, 0), footer_text, font=footer_font)
    footer_x = width - 96 - (footer_bbox[2] - footer_bbox[0])
    draw.text((footer_x, height - 92), footer_text, font=footer_font, fill="#f8fafc")

    output = io.BytesIO()
    image.save(output, format="PNG", optimize=True)
    return output.getvalue()


def _sitemap_entries() -> List[Dict[str, str]]:
    base = _public_base_url()
    now_iso = datetime.utcnow().date().isoformat()
    entries = [
        {"loc": f"{base}/", "changefreq": "daily", "priority": "1.0", "lastmod": now_iso},
        {"loc": f"{base}/format", "changefreq": "monthly", "priority": "0.8", "lastmod": now_iso},
        {"loc": f"{base}/statistics", "changefreq": "daily", "priority": "0.8", "lastmod": now_iso},
        {"loc": f"{base}/pabustats", "changefreq": "weekly", "priority": "0.8", "lastmod": now_iso},
        {"loc": f"{base}/details", "changefreq": "daily", "priority": "0.7", "lastmod": now_iso},
        {"loc": f"{base}/details?tab=categories", "changefreq": "daily", "priority": "0.7", "lastmod": now_iso},
        {"loc": f"{base}/details?tab=beneficiaries", "changefreq": "daily", "priority": "0.7", "lastmod": now_iso},
        {"loc": f"{base}/details?tab=rules", "changefreq": "daily", "priority": "0.7", "lastmod": now_iso},
        {"loc": f"{base}/comments", "changefreq": "daily", "priority": "0.7", "lastmod": now_iso},
        {"loc": f"{base}/tools", "changefreq": "monthly", "priority": "0.6", "lastmod": now_iso},
        {"loc": f"{base}/upload", "changefreq": "monthly", "priority": "0.6", "lastmod": now_iso},
        {"loc": f"{base}/citations", "changefreq": "monthly", "priority": "0.6", "lastmod": now_iso},
        {"loc": f"{base}/about", "changefreq": "monthly", "priority": "0.5", "lastmod": now_iso},
        {"loc": f"{base}/contact", "changefreq": "yearly", "priority": "0.4", "lastmod": now_iso},
    ]
    entries.extend(_blog_sitemap_entries(base))
    return entries


@bp.route("/")
def home():
    # Initial load: get first 20 tiles
    tiles, total = _search_tiles(limit=20)
    return render_template("index.html", tiles=tiles, count=total)


@bp.route("/robots.txt")
def robots_txt():
    base = _public_base_url()
    lines = [
        "User-agent: *",
        "Allow: /",
        "Disallow: /admin/",
        "Disallow: /api/",
        "Disallow: /download/",
        "Disallow: /preview/",
        "Disallow: /visualize/",
        f"# Blog feed: {base}/feed.xml",
        f"Sitemap: {base}/sitemap.xml",
    ]
    return Response("\n".join(lines) + "\n", mimetype="text/plain")


@bp.route("/feed.xml")
def feed_xml():
    base = _public_base_url()
    posts = _list_blog_posts()
    updated = (
        datetime.combine(posts[0].published_on, datetime.min.time()).isoformat() + "Z"
        if posts
        else datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
    )

    parts = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<feed xmlns="http://www.w3.org/2005/Atom">',
        "  <title>Pabulib Blog</title>",
        f"  <id>{_xml_escape(base)}/blog</id>",
        f"  <link href=\"{_xml_escape(base)}/feed.xml\" rel=\"self\" />",
        f"  <link href=\"{_xml_escape(base)}/blog\" rel=\"alternate\" />",
        f"  <updated>{updated}</updated>",
        "  <author><name>Pabulib</name></author>",
        "  <subtitle>Updates, announcements, and notes from the Pabulib project.</subtitle>",
    ]

    for post in posts:
        post_url = f"{base}/blog/{post.slug}"
        post_updated = datetime.combine(
            post.published_on, datetime.min.time()
        ).isoformat() + "Z"
        parts.extend(
            [
                "  <entry>",
                f"    <title>{_xml_escape(post.title)}</title>",
                f"    <id>{_xml_escape(post_url)}</id>",
                f"    <link href=\"{_xml_escape(post_url)}\" rel=\"alternate\" />",
                f"    <updated>{post_updated}</updated>",
                f"    <published>{post_updated}</published>",
                f"    <summary>{_xml_escape(post.summary)}</summary>",
                f"    <author><name>{_xml_escape(post.author)}</name></author>",
                f"    <content type=\"html\">{_xml_escape(post.body_html)}</content>",
                "  </entry>",
            ]
        )

    parts.append("</feed>")
    return Response("\n".join(parts) + "\n", mimetype="application/atom+xml")


@bp.route("/sitemap.xml")
def sitemap_xml():
    parts = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">',
    ]
    for entry in _sitemap_entries():
        parts.extend(
            [
                "  <url>",
                f"    <loc>{_xml_escape(entry['loc'])}</loc>",
                f"    <lastmod>{entry['lastmod']}</lastmod>",
                f"    <changefreq>{entry['changefreq']}</changefreq>",
                f"    <priority>{entry['priority']}</priority>",
                "  </url>",
            ]
        )
    parts.append("</urlset>")
    return Response("\n".join(parts) + "\n", mimetype="application/xml")


@bp.route("/api/search")
def api_search():
    # Parse args
    query = request.args.get("search")
    country = request.args.get("country")
    city = request.args.get("city")
    year = request.args.get("year")
    
    votes_min = request.args.get("votes_min", type=int)
    votes_max = request.args.get("votes_max", type=int)
    projects_min = request.args.get("projects_min", type=int)
    projects_max = request.args.get("projects_max", type=int)
    len_min = request.args.get("len_min", type=float)
    len_max = request.args.get("len_max", type=float)
    
    vote_type = request.args.get("type")
    rule = request.args.get("rule")
    
    exclude_fully = request.args.get("exclude_fully") == "true"
    exclude_experimental = request.args.get("exclude_experimental") == "true"
    
    require_geo = request.args.get("require_geo") == "true"
    require_beneficiaries = (
        request.args.get("require_beneficiaries") == "true"
        or request.args.get("require_target") == "true"
    )
    require_category = request.args.get("require_category") == "true"
    require_new = request.args.get("require_new") == "true"
    
    order_by = request.args.get("order_by", "quality")
    order_dir = request.args.get("order_dir", "desc")
    
    limit = request.args.get("limit", 50, type=int)
    offset = request.args.get("offset", 0, type=int)
    
    tiles, total = _search_tiles(
        query=query,
        country=country,
        city=city,
        year=year,
        votes_min=votes_min,
        votes_max=votes_max,
        projects_min=projects_min,
        projects_max=projects_max,
        len_min=len_min,
        len_max=len_max,
        vote_type=vote_type,
        rule=rule,
        exclude_fully=exclude_fully,
        exclude_experimental=exclude_experimental,
        require_geo=require_geo,
        require_beneficiaries=require_beneficiaries,
        require_category=require_category,
        require_new=require_new,
        order_by=order_by,
        order_dir=order_dir,
        limit=limit,
        offset=offset,
    )
    
    return jsonify({
        "tiles": tiles,
        "total": total,
        "limit": limit,
        "offset": offset
    })


@bp.route("/api/options")
def api_options():
    query = request.args.get("search")
    country = request.args.get("country")
    city = request.args.get("city")
    year = request.args.get("year")

    votes_min = request.args.get("votes_min", type=int)
    votes_max = request.args.get("votes_max", type=int)
    projects_min = request.args.get("projects_min", type=int)
    projects_max = request.args.get("projects_max", type=int)
    len_min = request.args.get("len_min", type=float)
    len_max = request.args.get("len_max", type=float)

    vote_type = request.args.get("type")
    rule = request.args.get("rule")

    exclude_fully = request.args.get("exclude_fully") == "true"
    exclude_experimental = request.args.get("exclude_experimental") == "true"

    require_geo = request.args.get("require_geo") == "true"
    require_beneficiaries = (
        request.args.get("require_beneficiaries") == "true"
        or request.args.get("require_target") == "true"
    )
    require_category = request.args.get("require_category") == "true"
    require_new = request.args.get("require_new") == "true"

    options = _get_filter_options()
    availability = _get_filter_availability(
        query=query,
        country=country,
        city=city,
        year=year,
        votes_min=votes_min,
        votes_max=votes_max,
        projects_min=projects_min,
        projects_max=projects_max,
        len_min=len_min,
        len_max=len_max,
        vote_type=vote_type,
        rule=rule,
        exclude_fully=exclude_fully,
        exclude_experimental=exclude_experimental,
        require_geo=require_geo,
        require_beneficiaries=require_beneficiaries,
        require_category=require_category,
        require_new=require_new,
    )
    options.update(availability)
    return jsonify(options)


@bp.route("/api/tiles")
def api_tiles():
    tiles = _get_tiles_cached()
    return jsonify(tiles)


@bp.route("/format")
def format_page():
    return render_template("format.html")


@bp.route("/tools")
def tools_page():
    return render_template("tools.html")


@bp.route("/blog")
def blog_index():
    selected_tag = (request.args.get("tag") or "").strip() or None
    posts = _list_blog_posts(tag=selected_tag)
    return render_template(
        "blog_index.html",
        posts=posts,
        tags=_list_blog_tags(),
        selected_tag=selected_tag,
        social_image_version=_current_blog_social_image_version(
            selected_tag or "blog-index"
        ),
    )


@bp.route("/blog/og-image.png")
def blog_index_og_image():
    selected_tag = (request.args.get("tag") or "").strip() or None
    title = "Pabulib Blog"
    summary = (
        "Updates about the Pabulib website, plus analyses, research, and tooling "
        "related to participatory budgeting."
    )
    eyebrow = "Blog"
    tags: List[str] = []

    if selected_tag:
        title = f"Pabulib Blog: {selected_tag}"
        summary = f"Posts tagged {selected_tag} on Pabulib."
        eyebrow = f"Blog / {selected_tag}"
        tags = [selected_tag]

    image_bytes = _blog_social_image_png(
        title=title,
        summary=summary,
        eyebrow=eyebrow,
        tags=tags,
    )
    response = Response(image_bytes, mimetype="image/png")
    response.headers["Cache-Control"] = "no-store, max-age=0"
    return response


@bp.route("/blog/<slug>")
def blog_post(slug: str):
    post = _get_blog_post(slug)
    if post is None:
        abort(404)
    return render_template("blog_post.html", post=post)


@bp.route("/blog/<slug>/og-image.png")
def blog_post_og_image(slug: str):
    post = _get_blog_post(slug)
    if post is None:
        abort(404)

    image_bytes = _blog_social_image_png(
        title=post.title,
        summary=post.summary,
        eyebrow=post.published_on.strftime("%d %b %Y"),
        tags=post.tags,
    )
    response = Response(image_bytes, mimetype="image/png")
    response.headers["Cache-Control"] = "no-store, max-age=0"
    return response


@bp.route("/citations")
def citations_page():
    # Parse bib.bib and pass publications to the template
    import bibtexparser

    bib_path = Path(__file__).parent.parent / "docs" / "bib.bib"
    publications = []
    if bib_path.exists():
        with open(bib_path, "r", encoding="utf-8") as bibfile:
            bib_database = bibtexparser.load(bibfile)
            for entry in bib_database.entries:
                authors_raw = entry.get("author", "")
                year = entry.get("year", "")
                title = entry.get("title", "")
                url = entry.get("url", "")
                # Split authors only by " and "
                authors_list = [
                    a
                    for a in authors_raw.replace("\n", " ").split(" and ")
                    if a.strip()
                ]
                authors = []
                for author in authors_list:
                    parts = author.split()
                    if len(parts) > 1:
                        firstname = parts[-1]
                        firstname = firstname.replace(",", " ")
                        surname = parts[0]
                        surname = surname.replace(",", " ")
                        authors.append(f"{firstname[0]}. {surname}")
                    elif parts:
                        authors.append(parts[0])
                authors_str = ", ".join(authors)
                publications.append(
                    {"authors": authors_str, "year": year, "title": title, "url": url}
                )
    return render_template("citations.html", publications=publications)


@bp.get("/publications")
def publications_alias():
    """Legacy alias kept for old links and search engine history."""
    return redirect(url_for("main.citations_page"), code=301)


@bp.get("/code")
def code_alias():
    """Legacy alias that now points to the public source repository."""
    return redirect("https://github.com/pabulib/pabulib_front", code=301)


@bp.get("/Pabulib_A_Participatory_Budgeting_Library.pdf")
def pabulib_paper_alias():
    """Legacy paper URL kept alive for historical links."""
    return redirect("https://arxiv.org/pdf/2012.06539", code=301)


@bp.route("/about")
def about_page():
    return render_template("about.html")


@bp.route("/cookies")
def cookies_page():
    return render_template("cookies.html")


@bp.route("/contact")
def contact_page():
    return render_template("contact.html", now=datetime.now())


@bp.get("/newsletter")
def newsletter_page():
    return render_template("newsletter.html")


@bp.post("/newsletter/signup")
@limiter.limit("5/hour; 15/day")
def newsletter_signup():
    try:
        payload = request.get_json(force=True, silent=True) or {}
    except Exception:
        payload = {}

    form_values = payload if payload else request.form
    form_is_valid, form_error = _validate_newsletter_form(form_values)
    if not form_is_valid:
        _log_security_event(
            current_app.logger,
            "newsletter_signup_rejected",
            reason=form_error,
        )
        if form_error == "bot":
            # Do not teach honeypot-aware bots which field exposed them.
            return jsonify(
                {
                    "ok": True,
                    "message": "Almost done. Please check your email and confirm your signup.",
                }
            )
        return (
            jsonify(
                {
                    "ok": False,
                    "error": "The signup form expired. Please refresh the page and try again.",
                }
            ),
            400,
        )

    turnstile_is_valid, turnstile_error = _validate_turnstile(form_values)
    if not turnstile_is_valid:
        _log_security_event(
            current_app.logger,
            "newsletter_signup_rejected",
            reason=f"turnstile_{turnstile_error}",
        )
        status = 503 if turnstile_error in {"configuration", "unavailable"} else 400
        return (
            jsonify(
                {
                    "ok": False,
                    "error": (
                        "Spam protection is temporarily unavailable. Please try again later."
                        if status == 503
                        else "Please complete the anti-spam check and try again."
                    ),
                }
            ),
            status,
        )

    email = (payload.get("email") or request.form.get("email") or "").strip().lower()
    name = (payload.get("name") or request.form.get("name") or "").strip()
    name = re.sub(r"\s+", " ", name)[:120]
    source = (
        payload.get("source") or request.form.get("source") or "banner"
    ).strip()[:64]
    if not _validate_email_address(email):
        return (
            jsonify({"ok": False, "error": "Please enter a valid email address."}),
            400,
        )
    if not name:
        return (
            jsonify({"ok": False, "error": "Please enter your name."}),
            400,
        )

    now = datetime.utcnow()
    confirm_token = uuid.uuid4().hex
    unsubscribe_token = ""
    confirm_subject = ""
    confirm_body_markdown = ""
    header_markdown = ""
    footer_markdown = ""
    with get_session() as s:
        header_template = _get_newsletter_template(s, "header")
        footer_template = _get_newsletter_template(s, "footer")
        confirm_template = _get_newsletter_template(s, "confirm")
        stats_placeholders = _newsletter_stats_placeholders()
        header_markdown = _render_template_text(header_template.body_markdown, name=name)
        footer_markdown = _render_template_text(footer_template.body_markdown, name=name)
        confirm_subject = _render_template_text(
            confirm_template.subject, name=name, extra=stats_placeholders
        )
        confirm_body_markdown = _render_template_text(
            confirm_template.body_markdown,
            name=name,
            extra=stats_placeholders,
        )
        subscriber = (
            s.query(NewsletterSubscriber)
            .filter(NewsletterSubscriber.email == email)
            .one_or_none()
        )
        if subscriber is not None and subscriber.status in {"active", "not_confirmed"}:
            message = (
                "This email is already subscribed."
                if subscriber.status == "active"
                else "This email is already waiting for confirmation. Please check your inbox."
            )
            return jsonify({"ok": False, "error": message}), 409
        if subscriber is None:
            subscriber = NewsletterSubscriber(
                email=email,
                name=name or None,
                is_active=False,
                status="not_confirmed",
                unsubscribe_token=uuid.uuid4().hex,
                confirm_token=confirm_token,
                source=source or "banner",
            )
            s.add(subscriber)
        else:
            subscriber.is_active = False
            subscriber.status = "not_confirmed"
            subscriber.name = name
            subscriber.confirm_token = confirm_token
            subscriber.unsubscribed_at = None
            subscriber.confirmed_at = None
            subscriber.source = source or subscriber.source
        unsubscribe_token = subscriber.unsubscribe_token

    try:
        _send_confirmation_email(
            recipient_email=email,
            recipient_name=name,
            confirm_token=confirm_token,
            unsubscribe_token=unsubscribe_token,
            subject=confirm_subject,
            body_html=_render_markdown(confirm_body_markdown),
            body_text=_newsletter_plain_text(confirm_body_markdown),
            header_html=_render_markdown(header_markdown),
            footer_html=_render_markdown(footer_markdown),
            footer_text=_newsletter_plain_text(footer_markdown),
        )
    except Exception as exc:
        current_app.logger.exception("newsletter_confirmation_send_failed")
        return (
            jsonify(
                {
                    "ok": False,
                    "error": "Signup was saved, but the confirmation email could not be sent.",
                }
            ),
            500,
        )

    try:
        _send_new_subscriber_notification(
            admin_email=os.environ.get(
                "NEWSLETTER_SIGNUP_NOTIFY_EMAIL", "itjaniszewski@gmail.com"
            ),
            subscriber_email=email,
            subscriber_name=name,
            status="not_confirmed",
        )
    except Exception:
        current_app.logger.exception("newsletter_signup_notification_failed")

    return jsonify(
        {
            "ok": True,
            "message": "Almost done. Please check your email and confirm your signup.",
        }
    )


@bp.route("/newsletter/confirm/<token>")
def newsletter_confirm(token: str):
    clean_token = (token or "").strip()
    if not re.fullmatch(r"[a-f0-9]{32}", clean_token):
        abort(404)

    found = False
    already_confirmed = False
    welcome_payload = None
    with get_session() as s:
        subscriber = (
            s.query(NewsletterSubscriber)
            .filter(NewsletterSubscriber.confirm_token == clean_token)
            .one_or_none()
        )
        if subscriber is not None:
            found = True
            already_confirmed = subscriber.status == "active" and subscriber.is_active
            subscriber.is_active = True
            subscriber.status = "active"
            subscriber.confirmed_at = subscriber.confirmed_at or datetime.utcnow()
            subscriber.unsubscribed_at = None
            if not already_confirmed:
                header_template = _get_newsletter_template(s, "header")
                footer_template = _get_newsletter_template(s, "footer")
                welcome_template = _get_newsletter_template(s, "welcome")
                header_markdown = _render_template_text(
                    header_template.body_markdown,
                    name=subscriber.name or "",
                )
                footer_markdown = _render_template_text(
                    footer_template.body_markdown,
                    name=subscriber.name or "",
                )
                welcome_body_markdown = _render_template_text(
                    welcome_template.body_markdown,
                    name=subscriber.name or "",
                    extra=_newsletter_stats_placeholders(),
                )
                welcome_payload = {
                    "recipient_email": subscriber.email,
                    "recipient_name": subscriber.name or "",
                    "unsubscribe_token": subscriber.unsubscribe_token,
                    "subject": _render_template_text(
                        welcome_template.subject,
                        name=subscriber.name or "",
                        extra=_newsletter_stats_placeholders(),
                    ),
                    "body_html": _render_markdown(welcome_body_markdown),
                    "body_text": _newsletter_plain_text(welcome_body_markdown),
                    "header_html": _render_markdown(header_markdown),
                    "footer_html": _render_markdown(footer_markdown),
                    "footer_text": _newsletter_plain_text(footer_markdown),
                }

    if welcome_payload:
        try:
            _send_welcome_email(**welcome_payload)
        except Exception:
            current_app.logger.exception("newsletter_welcome_send_failed")

    return render_template(
        "newsletter_confirm.html",
        found=found,
        already_confirmed=already_confirmed,
    )


@bp.route("/newsletter/unsubscribe/<token>", methods=["GET", "POST"])
def newsletter_unsubscribe(token: str):
    clean_token = (token or "").strip()
    if not re.fullmatch(r"[a-f0-9]{32}", clean_token):
        abort(404)

    found = False
    unsubscribed = False
    subscriber_email = ""
    subscriber_name = ""
    comment = (request.form.get("comment") or "").strip()
    if len(comment) > 2000:
        comment = comment[:2000]
    with get_session() as s:
        subscriber = (
            s.query(NewsletterSubscriber)
            .filter(NewsletterSubscriber.unsubscribe_token == clean_token)
            .one_or_none()
        )
        if subscriber is not None:
            found = True
            subscriber_email = subscriber.email
            subscriber_name = subscriber.name or ""
            if (
                request.method == "POST"
                or request.headers.get("List-Unsubscribe") == "One-Click"
            ):
                subscriber.is_active = False
                subscriber.status = "unsubscribed"
                subscriber.unsubscribed_at = datetime.utcnow()
                unsubscribed = True

    if (
        request.method == "POST"
        or request.headers.get("List-Unsubscribe") == "One-Click"
    ):
        if found:
            try:
                _send_unsubscribe_feedback_notification(
                    admin_email=os.environ.get(
                        "NEWSLETTER_UNSUBSCRIBE_NOTIFY_EMAIL",
                        os.environ.get(
                            "NEWSLETTER_SIGNUP_NOTIFY_EMAIL",
                            "itjaniszewski@gmail.com",
                        ),
                    ),
                    subscriber_email=subscriber_email,
                    subscriber_name=subscriber_name,
                    comment=comment,
                )
            except Exception:
                current_app.logger.exception("newsletter_unsubscribe_feedback_failed")
        if request.headers.get("List-Unsubscribe") == "One-Click":
            return jsonify({"ok": found})
    return render_template(
        "newsletter_unsubscribe.html",
        found=found,
        unsubscribed=unsubscribed,
        subscriber_email=subscriber_email,
    )


@bp.get("/upload")
def upload_page():
    """Public page to validate .pb files and send them for acceptance."""
    settings = _load_upload_settings()
    tiles = _list_public_tmp_tiles()
    checker_version = None
    try:
        checker_version = _get_checker_version()
    except Exception:
        checker_version = None
    return render_template(
        "upload.html",
        upload_settings=settings,
        tiles=tiles,
        count=len(tiles),
        checker_version=checker_version,
    )


@bp.get("/check")
def check_page():
    """Alias path: redirect to /upload to keep a single canonical URL."""
    return redirect(url_for("main.upload_page"), code=302)


def _public_session_dir() -> Path:
    """Stable temp dir per user session for public uploads."""
    key = session.get("public_tmp_key")
    if not key:
        key = uuid.uuid4().hex
        session["public_tmp_key"] = key
    base = _public_waiting_room_base_dir()
    _cleanup_stale_subdirs(
        base,
        max_age_seconds=int(os.environ.get("PUBLIC_UPLOAD_TTL_HOURS", "24")) * 3600,
        skip_names={str(key)},
    )
    p = base / key
    try:
        p.mkdir(mode=0o700, parents=True, exist_ok=True)
    except Exception:
        p.mkdir(parents=True, exist_ok=True)
    return p


def _list_public_tmp_tiles() -> list[dict]:
    """Build rich tiles for the public upload session, mirroring admin preview."""
    tmp_dir = _public_session_dir()
    tiles: list[dict] = []
    for p in sorted(tmp_dir.glob("*.pb")):
        if not _is_safe_regular_file(p, tmp_dir):
            continue
        try:
            # Parse PB to a tile dict and format to preview shape like admin
            parsed = _parse_pb_to_tile(p)
            tile_data = _format_preview_tile(parsed)
            tile_data["file_name"] = p.name  # ensure filename is the session one
            # Determine if this would overwrite an existing current dataset (by webpage_name)
            try:
                webpage_name = (tile_data.get("webpage_name") or "").strip()
                exists_conflict = False
                if webpage_name:
                    with get_session() as s:
                        exists_conflict = (
                            s.query(PBFile.id)
                            .filter(
                                PBFile.webpage_name == webpage_name,
                                PBFile.is_current == True,  # noqa: E712
                            )
                            .first()
                            is not None
                        )
                tile_data["exists_conflict"] = bool(exists_conflict)
            except Exception:
                tile_data["exists_conflict"] = False

            # Cached validation (reuse and cache to avoid re-validating constantly)
            validation_cache_path = tmp_dir / f".{p.name}.validation.json"
            validation = None
            try:
                if (
                    validation_cache_path.exists()
                    and validation_cache_path.stat().st_mtime >= p.stat().st_mtime
                ):
                    with open(validation_cache_path, "r") as f:
                        validation = json.load(f)
            except Exception:
                validation = None
            if validation is None:
                validation = validate_pb_file(p)
                try:
                    with open(validation_cache_path, "w") as f:
                        json.dump(validation, f)
                except Exception:
                    pass

            tile_data["validation"] = validation
            tile_data["validation_summary"] = format_validation_summary(validation)
            issue_counts = count_issues(validation)
            tile_data["error_count"] = issue_counts.get("errors", 0)
            tile_data["warning_count"] = issue_counts.get("warnings", 0)

            tiles.append(tile_data)
        except Exception as e:
            # Provide a minimal error tile with a visible validation error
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
                        "error_message": f"Parse error: {e.__class__.__name__}: {str(e)}. File likely corrupted or malformed.",
                    },
                    "validation_summary": f"⚠ Parse error: {e.__class__.__name__}: {str(e)}. File likely corrupted.",
                    "error_count": 0,
                    "warning_count": 0,
                }
            )
    return tiles


@bp.post("/upload/upload")
@limiter.limit("15/minute; 300/day")
def upload_upload_batch():
    """Upload multiple .pb files into the user's session tmp area.
    Performs security checks and basic de-duplication by webpage_name.
    Returns JSON with per-file results.
    """
    if "files" not in request.files:
        return jsonify({"ok": False, "error": "No files part"}), 400

    files = request.files.getlist("files")
    if not files:
        return jsonify({"ok": False, "error": "No files provided"}), 400

    settings = _load_upload_settings()
    max_mb = int(settings.get("max_file_mb", 10))
    max_bytes = max_mb * 1024 * 1024
    max_batch = int(settings.get("max_batch", 100))
    if len(files) > max_batch:
        return (
            jsonify(
                {
                    "ok": False,
                    "error": f"Too many files. Max per upload is {max_batch}.",
                }
            ),
            400,
        )

    tmp_dir = _public_session_dir()
    # Optional flag to replace existing session files with same standardized name
    force_replace_flag = str(request.form.get("force_replace") or "").lower() in {
        "1",
        "true",
        "yes",
    }
    existing = {p.name for p in tmp_dir.glob("*.pb") if _is_safe_regular_file(p, tmp_dir)}

    results = []
    saved = 0

    # --- Pass 1: save each upload to a private scratch path, run security checks,
    # and parse its META so we know the webpage_name it would resolve to. Nothing
    # is written under its final/canonical name yet, so a batch-wide collision
    # (detected below) can still be rejected atomically before any waiting-room
    # file is created or versioned.
    pending: list[dict] = []
    for f in files:
        name = (f.filename or "").strip()
        safe_name = normalize_storage_filename(name)
        if not safe_name or not _is_allowed_ext(safe_name):
            results.append(
                {
                    "ok": False,
                    "name": name or "(unnamed)",
                    "msg": "Only .pb files are allowed.",
                }
            )
            continue

        tmp_unique = tmp_dir / f"._incoming_{uuid.uuid4().hex}.pb"
        try:
            f.save(str(tmp_unique))
            try:
                if tmp_unique.stat().st_size > max_bytes:
                    results.append(
                        {
                            "ok": False,
                            "name": name,
                            "msg": f"File too large (> {max_mb} MB)",
                        }
                    )
                    tmp_unique.unlink(missing_ok=True)
                    continue
            except Exception:
                pass
            file_ok, file_error = _inspect_uploaded_file(tmp_unique)
            if not file_ok:
                results.append(
                    {
                        "ok": False,
                        "name": name,
                        "msg": file_error,
                    }
                )
                tmp_unique.unlink(missing_ok=True)
                _log_security_event(
                    current_app.logger,
                    "public_upload_rejected",
                    name=name,
                    reason=file_error,
                    remote_addr=request.remote_addr,
                )
                continue
            formula_hits = _detect_formula_cells(tmp_unique)
            if formula_hits:
                results.append(
                    {
                        "ok": False,
                        "name": name,
                        "msg": "Potential spreadsheet formula content detected at " + ", ".join(formula_hits),
                    }
                )
                tmp_unique.unlink(missing_ok=True)
                _log_security_event(
                    current_app.logger,
                    "public_upload_rejected",
                    name=name,
                    reason="formula_injection",
                    hits=formula_hits,
                    remote_addr=request.remote_addr,
                )
                continue

            try:
                tile = _parse_pb_to_tile(tmp_unique)
            except Exception as e:
                results.append(
                    {
                        "ok": False,
                        "name": name,
                        "msg": f"Failed to parse file: {e}",
                    }
                )
                tmp_unique.unlink(missing_ok=True)
                continue

            info = BatchFileWebpageInfo.from_tile(name or safe_name, tile)
            pending.append(
                {
                    "name": name,
                    "safe_name": safe_name,
                    "tmp_unique": tmp_unique,
                    "tile": tile,
                    "info": info,
                }
            )
        except Exception as e:
            try:
                tmp_unique.unlink(missing_ok=True)
            except Exception:
                pass
            results.append(
                {
                    "ok": False,
                    "name": name,
                    "msg": f"Upload failed: {e.__class__.__name__}: {str(e)}",
                }
            )

    # --- Pass 2: reject the WHOLE batch atomically if any two files in it would
    # resolve to the same webpage_name (comparing stripped + casefolded values).
    # No file from this batch is saved to the session waiting room in that case.
    collisions = _find_webpage_name_collisions(item["info"] for item in pending)
    if collisions:
        for item in pending:
            try:
                item["tmp_unique"].unlink(missing_ok=True)
            except Exception:
                pass
            results.append(
                {
                    "ok": False,
                    "name": item["name"],
                    "webpage_name": item["info"].webpage_name,
                    "msg": "Upload rejected: this file's webpage_name collides with "
                    "another file in the same batch. No files from this batch were saved.",
                }
            )
        _log_security_event(
            current_app.logger,
            "public_upload_batch_rejected",
            reason="webpage_name_collision",
            collisions=_collisions_to_payload(collisions),
            remote_addr=request.remote_addr,
        )
        return jsonify(
            {
                "ok": False,
                "batch_rejected": True,
                "error": _format_webpage_name_collision_message(collisions),
                "collisions": _collisions_to_payload(collisions),
                "results": results,
            }
        )

    # --- Pass 3: no intra-batch collision; proceed with the existing single-file
    # de-duplication against files already present in this session, and surface
    # (informational only) whether each webpage_name matches a currently
    # published dataset.
    with get_session() as s:
        for item in pending:
            name = item["name"]
            safe_name = item["safe_name"]
            tmp_unique = item["tmp_unique"]
            info = item["info"]
            webpage_name = info.webpage_name
            try:
                target_name = (
                    normalize_storage_filename(f"{webpage_name}.pb")
                    if webpage_name
                    else safe_name
                )
                exists_conflict = False
                if webpage_name:
                    try:
                        exists_conflict = (
                            s.query(PBFile.id)
                            .filter(
                                PBFile.webpage_name == webpage_name,
                                PBFile.is_current == True,  # noqa: E712
                            )
                            .first()
                            is not None
                        )
                    except Exception:
                        exists_conflict = False
                if target_name in existing or (tmp_dir / target_name).exists():
                    if not force_replace_flag:
                        # Duplicate in this session; reject (client may re-upload with force)
                        results.append(
                            {
                                "ok": False,
                                "name": name,
                                "msg": f"Duplicate webpage_name. A file named {target_name} is already uploaded in this session.",
                                "webpage_name": webpage_name
                                or target_name.rsplit(".", 1)[0],
                            }
                        )
                        tmp_unique.unlink(missing_ok=True)
                        continue
                    # Force replace: allow overwrite atomically
                    try:
                        if (tmp_dir / target_name).exists() and (tmp_dir / target_name).is_symlink():
                            raise ValueError("Unsafe destination path")
                        (tmp_dir / target_name).unlink(missing_ok=True)
                    except Exception:
                        pass

                dest = tmp_dir / target_name
                tmp_unique.replace(dest)
                existing.add(target_name)
                saved += 1
                results.append(
                    {
                        "ok": True,
                        "name": target_name,
                        "webpage_name": webpage_name or target_name.rsplit(".", 1)[0],
                        "exists_conflict": bool(exists_conflict),
                        "msg": "Uploaded to session.",
                    }
                )
                _log_security_event(
                    current_app.logger,
                    "public_upload_saved",
                    name=target_name,
                    remote_addr=request.remote_addr,
                )
            except Exception as e:
                try:
                    tmp_unique.unlink(missing_ok=True)
                except Exception:
                    pass
                results.append(
                    {
                        "ok": False,
                        "name": name,
                        "msg": f"Upload failed: {e.__class__.__name__}: {str(e)}",
                    }
                )

    return jsonify(
        {
            "ok": True,
            "saved": saved,
            "results": results,
            "existing_count": len(existing),
        }
    )


@bp.post("/upload/submit_selected")
@limiter.limit("5/minute; 50/day")
def upload_submit_selected():
    """Copy selected valid files from the user's session tmp to the admin tmp with email sidecar."""
    try:
        payload = request.get_json(force=True, silent=False) or {}
    except Exception:
        payload = {}
    files = payload.get("files") or []
    email = (payload.get("email") or "").strip()
    submitter_name = re.sub(r"\s+", " ", (payload.get("name") or "").strip())[:120]

    if not submitter_name:
        return jsonify({"ok": False, "error": "Name required"}), 400
    if not _validate_email_address(email):
        return jsonify({"ok": False, "error": "Valid email required"}), 400
    if not isinstance(files, list) or not files:
        return jsonify({"ok": False, "error": "No files selected"}), 400

    # Limit batch size
    settings = _load_upload_settings()
    max_batch = int(settings.get("max_batch", 100))
    if len(files) > max_batch:
        return (
            jsonify({"ok": False, "error": f"Too many files. Max is {max_batch}."}),
            400,
        )

    tmp_dir = _public_session_dir()

    from .routes_admin import _tmp_upload_dir  # local import to avoid cycles

    admin_tmp = _tmp_upload_dir()
    saved = 0
    results = []
    for name in files:
        safe = secure_filename(str(name))
        src = tmp_dir / safe
        if not safe or not _is_allowed_ext(safe) or not _is_safe_regular_file(src, tmp_dir):
            results.append({"ok": False, "name": name, "msg": "Not found"})
            continue
        formula_hits = _detect_formula_cells(src)
        if formula_hits:
            results.append(
                {
                    "ok": False,
                    "name": safe,
                    "msg": "Potential spreadsheet formula content detected at " + ", ".join(formula_hits),
                }
            )
            continue
        # Validate before copying (use cache if available)
        validation_cache_path = tmp_dir / f".{safe}.validation.json"
        validation = None
        if validation_cache_path.exists():
            try:
                with open(validation_cache_path, "r") as f:
                    validation = json.load(f)
            except Exception:
                validation = None
        if validation is None:
            validation = validate_pb_file(src)
            try:
                with open(validation_cache_path, "w") as f:
                    json.dump(validation, f)
            except Exception:
                pass
        if not validation.get("valid"):
            results.append(
                {
                    "ok": False,
                    "name": safe,
                    "msg": "File is not valid; cannot submit",
                }
            )
            continue

        # Compute destination, avoiding collisions by suffixing
        dest = admin_tmp / safe
        if dest.exists() and dest.is_symlink():
            results.append({"ok": False, "name": safe, "msg": "Unsafe destination path"})
            continue
        if dest.exists():
            stem, suff = dest.stem, dest.suffix
            i = 1
            while True:
                alt = admin_tmp / f"{stem}_{i}{suff}"
                if not alt.exists():
                    dest = alt
                    break
                i += 1
        try:
            # Copy bytes
            dest.write_bytes(src.read_bytes())
            admin_validation_cache_path = admin_tmp / f".{dest.name}.validation.json"
            try:
                admin_validation_cache_path.write_text(
                    json.dumps(validation), encoding="utf-8"
                )
            except Exception:
                pass
            # Write sidecar marker with contributor contact data
            marker = {
                "public_submission": True,
                "email": email,
                "name": submitter_name,
            }
            (admin_tmp / f".{dest.name}.public.json").write_text(
                json.dumps(marker), encoding="utf-8"
            )
            # Remove from session tmp
            try:
                src.unlink()
            except Exception:
                pass
            try:
                # remove cached validation if present
                (tmp_dir / f".{safe}.validation.json").unlink()
            except Exception:
                pass
            saved += 1
            results.append({"ok": True, "name": dest.name, "msg": "Submitted"})
            _log_security_event(
                current_app.logger,
                "public_submission_saved",
                name=dest.name,
                email=email,
                submitter_name=submitter_name,
                remote_addr=request.remote_addr,
            )
        except Exception as e:
            results.append(
                {
                    "ok": False,
                    "name": safe,
                    "msg": f"Failed to submit: {e.__class__.__name__}: {str(e)}",
                }
            )

    if saved > 0:
        uploaded_names = [r["name"] for r in results if r.get("ok")]
        _capture_public_submission_sentry(email, uploaded_names)
        _send_upload_template_mail(
            event="upload_received",
            recipient_email=email,
            recipient_name=submitter_name,
            file_names=uploaded_names,
            reason="Public upload submitted for admin review.",
        )

    return jsonify({"ok": True, "saved": saved, "results": results})


@bp.post("/upload/delete_selected")
@limiter.limit("15/minute; 300/day")
def upload_delete_selected():
    """Delete selected files from the user's session tmp area.
    Only .pb files in the current session directory are eligible.
    """
    try:
        payload = request.get_json(force=True, silent=False) or {}
    except Exception:
        payload = {}
    files = payload.get("files") or []
    if not isinstance(files, list) or not files:
        return jsonify({"ok": False, "error": "No files selected"}), 400

    tmp_dir = _public_session_dir()
    deleted = 0
    results = []
    for name in files:
        safe = secure_filename(str(name))
        if not safe or not _is_allowed_ext(safe):
            results.append({"ok": False, "name": name, "msg": "Invalid name"})
            continue
        p = tmp_dir / safe
        if not _is_safe_regular_file(p, tmp_dir):
            results.append({"ok": False, "name": safe, "msg": "Not found"})
            continue
        try:
            p.unlink()
            # Remove cached validation if present
            try:
                (tmp_dir / f".{safe}.validation.json").unlink()
            except Exception:
                pass
            deleted += 1
            results.append({"ok": True, "name": safe, "msg": "Deleted"})
        except Exception as e:
            results.append(
                {
                    "ok": False,
                    "name": safe,
                    "msg": f"Failed to delete: {e.__class__.__name__}: {str(e)}",
                }
            )

    return jsonify({"ok": True, "deleted": deleted, "results": results})


@bp.post("/upload/validate")
@limiter.limit("10/minute; 200/day")
def upload_validate():
    """Validate a single uploaded .pb file (no persistence). Returns JSON."""
    if "file" not in request.files:
        return jsonify({"ok": False, "error": "No file part"}), 400
    f = request.files["file"]
    email = (request.form.get("email") or "").strip()
    # Basic email sanity (optional): simple pattern
    if email and not _validate_email_address(email):
        return jsonify({"ok": False, "error": "Invalid email"}), 400

    name = (f.filename or "").strip()
    safe_name = normalize_storage_filename(name)
    if not safe_name:
        return jsonify({"ok": False, "error": "Empty filename"}), 400
    if not _is_allowed_ext(safe_name):
        return jsonify({"ok": False, "error": "Only .pb files are allowed"}), 400

    settings = _load_upload_settings()
    max_bytes = int(settings.get("max_file_mb", 10)) * 1024 * 1024
    # If content length known, enforce early
    clen = request.content_length or 0
    if clen and clen > max_bytes + 1024 * 64:  # small overhead wiggle
        return jsonify({"ok": False, "error": "File too large"}), 413

    tmp_dir = _public_tmp_dir()
    tmp_path = tmp_dir / safe_name
    try:
        f.save(str(tmp_path))
        # Post-save checks
        try:
            if tmp_path.stat().st_size > max_bytes:
                return jsonify({"ok": False, "error": "File too large"}), 413
        except Exception:
            pass
        file_ok, file_error = _inspect_uploaded_file(tmp_path)
        if not file_ok:
            return jsonify({"ok": False, "error": file_error}), 400
        formula_hits = _detect_formula_cells(tmp_path)
        if formula_hits:
            return jsonify(
                {
                    "ok": False,
                    "error": "Potential spreadsheet formula content detected at " + ", ".join(formula_hits),
                }
            ), 400

        # Validate using existing validator (creates its own sanitized temp and cleans it)
        validation = validate_pb_file(tmp_path)

        return jsonify(
            {
                "ok": True,
                "validation": validation,
                "email": email or None,
            }
        )
    finally:
        # Clean up uploaded file and temp folder
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except Exception:
            pass
        try:
            # Remove the unique folder
            tmp_dir.rmdir()
        except Exception:
            pass


@bp.post("/upload/submit")
@limiter.limit("5/minute; 50/day")
def upload_submit():
    """Accept a single valid .pb + email and store it in the admin tmp area with a public marker.
    This does NOT ingest to the library; admin will see it in /admin/upload with a label.
    """
    if "file" not in request.files:
        return jsonify({"ok": False, "error": "No file part"}), 400
    f = request.files["file"]
    email = (request.form.get("email") or "").strip()
    submitter_name = re.sub(r"\s+", " ", (request.form.get("name") or "").strip())[:120]
    if not submitter_name:
        return jsonify({"ok": False, "error": "Name required"}), 400
    if not _validate_email_address(email):
        return jsonify({"ok": False, "error": "Valid email required"}), 400
    name = (f.filename or "").strip()
    safe_name = normalize_storage_filename(name)
    if not safe_name or not _is_allowed_ext(safe_name):
        return jsonify({"ok": False, "error": "Only .pb files are allowed"}), 400

    settings = _load_upload_settings()
    max_bytes = int(settings.get("max_file_mb", 10)) * 1024 * 1024

    tmp_dir = _public_tmp_dir()
    tmp_path = tmp_dir / safe_name
    try:
        f.save(str(tmp_path))
        # size + text checks
        try:
            if tmp_path.stat().st_size > max_bytes:
                return jsonify({"ok": False, "error": "File too large"}), 413
        except Exception:
            pass
        file_ok, file_error = _inspect_uploaded_file(tmp_path)
        if not file_ok:
            return jsonify({"ok": False, "error": file_error}), 400
        formula_hits = _detect_formula_cells(tmp_path)
        if formula_hits:
            return jsonify(
                {
                    "ok": False,
                    "error": "Potential spreadsheet formula content detected at " + ", ".join(formula_hits),
                }
            ), 400

        # Validate and only proceed if valid
        validation = validate_pb_file(tmp_path)
        if not validation.get("valid"):
            return (
                jsonify(
                    {
                        "ok": False,
                        "error": "File is not valid",
                        "validation": validation,
                    }
                ),
                400,
            )

        # Copy into admin tmp with a sidecar marker containing email
        from .routes_admin import _tmp_upload_dir  # avoid cycle at top

        admin_tmp = _tmp_upload_dir()
        dest = admin_tmp / safe_name
        if dest.exists() and dest.is_symlink():
            return jsonify({"ok": False, "error": "Unsafe destination path"}), 400
        # If collision, add a short suffix
        if dest.exists():
            stem = dest.stem
            suffix = dest.suffix
            i = 1
            while True:
                alt = admin_tmp / f"{stem}_{i}{suffix}"
                if not alt.exists():
                    dest = alt
                    break
                i += 1
        # Write file
        content = tmp_path.read_bytes()
        dest.write_bytes(content)
        try:
            (admin_tmp / f".{dest.name}.validation.json").write_text(
                json.dumps(validation), encoding="utf-8"
            )
        except Exception:
            pass
        # Write marker file for admin UI (e.g., .<filename>.public.json)
        marker = {
            "public_submission": True,
            "email": email,
            "name": submitter_name,
        }
        (admin_tmp / f".{dest.name}.public.json").write_text(
            json.dumps(marker), encoding="utf-8"
        )

        _capture_public_submission_sentry(email, [dest.name])
        _send_upload_template_mail(
            event="upload_received",
            recipient_email=email,
            recipient_name=submitter_name,
            file_names=[dest.name],
            reason="Public upload submitted for admin review.",
        )
        _log_security_event(
            current_app.logger,
            "public_submission_saved",
            name=dest.name,
            email=email,
            submitter_name=submitter_name,
            remote_addr=request.remote_addr,
        )

        return jsonify(
            {"ok": True, "message": "Submitted for acceptance", "name": dest.name}
        )
    finally:
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except Exception:
            pass
        try:
            tmp_dir.rmdir()
        except Exception:
            pass


@bp.route("/comments")
def comments_page():
    (
        _map,
        rows,
        groups_by_comment_country,
        groups_by_comment_country_unit,
        groups_by_comment_country_unit_instance,
    ) = _aggregate_comments_cached()
    return render_template(
        "comments.html",
        rows=rows,
        groups_by_comment_country=groups_by_comment_country,
        groups_by_comment_country_unit=groups_by_comment_country_unit,
        groups_by_comment_country_unit_instance=groups_by_comment_country_unit_instance,
        total=len(rows),
    )


@bp.route("/details")
def details_page():
    tab = (request.args.get("tab") or "comments").strip().lower()
    if tab == "targets":
        tab = "beneficiaries"
    if tab not in {"comments", "categories", "beneficiaries", "rules"}:
        tab = "comments"

    # Always compute all three so tab switch is instant without extra calls
    (
        _map_cmt,
        rows_comments,
        groups_comments_country,
        groups_comments_country_unit,
        groups_comments_country_unit_instance,
    ) = _aggregate_comments_cached()

    (
        _map_cat,
        rows_categories,
        groups_categories_country,
        groups_categories_country_unit,
        groups_categories_country_unit_instance,
    ) = _aggregate_categories_cached()

    (
        _map_beneficiaries,
        rows_beneficiaries,
        groups_beneficiaries_country,
        groups_beneficiaries_country_unit,
        groups_beneficiaries_country_unit_instance,
    ) = _aggregate_beneficiaries_cached()

    (
        _map_rules,
        rows_rules,
        groups_rules_country,
        groups_rules_country_unit,
        groups_rules_country_unit_instance,
    ) = _aggregate_rules_cached()

    return render_template(
        "details.html",
        tab=tab,
        # comments
        rows_comments=rows_comments,
        groups_comments_country=groups_comments_country,
        groups_comments_country_unit=groups_comments_country_unit,
        groups_comments_country_unit_instance=groups_comments_country_unit_instance,
        total_comments=len(rows_comments),
        # categories
        rows_categories=rows_categories,
        groups_categories_country=groups_categories_country,
        groups_categories_country_unit=groups_categories_country_unit,
        groups_categories_country_unit_instance=groups_categories_country_unit_instance,
        total_categories=len(rows_categories),
        # beneficiaries
        rows_beneficiaries=rows_beneficiaries,
        groups_beneficiaries_country=groups_beneficiaries_country,
        groups_beneficiaries_country_unit=groups_beneficiaries_country_unit,
        groups_beneficiaries_country_unit_instance=groups_beneficiaries_country_unit_instance,
        total_beneficiaries=len(rows_beneficiaries),
        # rules
        rows_rules=rows_rules,
        groups_rules_country=groups_rules_country,
        groups_rules_country_unit=groups_rules_country_unit,
        groups_rules_country_unit_instance=groups_rules_country_unit_instance,
        total_rules=len(rows_rules),
    )


@bp.route("/statistics")
def statistics_page():
    totals, series = _aggregate_statistics_cached()
    # Provide some pre-formatted numbers for display
    formatted = {
        "files": _format_int(totals.get("total_files", 0)),
        "countries": _format_int(totals.get("total_countries", 0)),
        "cities": _format_int(totals.get("total_cities", 0)),
        "projects": _format_int(totals.get("total_projects", 0)),
        "votes": _format_int(totals.get("total_votes", 0)),
        "selected": _format_int(totals.get("total_selected_projects", 0)),
    }
    # Build per-currency budget list for display
    budgets_map: Dict[str, int] = totals.get("budget_by_currency", {}) or {}
    budgets_list = [
        {"currency": cur, "amount": _format_int(val)}
        for cur, val in sorted(
            budgets_map.items(), key=lambda kv: (kv[0] == "—", kv[0])
        )
    ]
    return render_template(
        "statistics.html",
        totals=totals,
        formatted=formatted,
        series=series,
        budgets_list=budgets_list,
    )


@bp.route("/download/<path:filename>")
def download(filename: str):
    # DB-only: resolve path from DB
    path = get_current_file_path(filename)
    if not path or not path.exists() or not path.is_file():
        abort(404)
    # Serve single files directly without creating a snapshot or exposing headers.
    return send_file(path, as_attachment=True)


@bp.route("/download-version/<int:file_id>")
def download_version(file_id: int):
    with get_session() as s:
        row = s.query(PBFile).filter(PBFile.id == file_id).one_or_none()
        if row is None:
            abort(404)
        path = Path(row.path)
        if not _is_safe_pb_record_path(path):
            abort(404)
        return send_file(path, as_attachment=True, download_name=row.file_name)


@bp.post("/download-selected")
def download_selected():
    use_permanent_link = _wants_permanent_link()
    filter_context = _parse_filter_context(request.form)
    names = request.form.getlist("files")
    # Deduplicate names to prevent issues with double submission (checkbox + hidden input)
    if names:
        names = list(set(names))
        
    # Allow select_all via form or query for symmetry with background route
    select_all = (request.form.get("select_all") == "true") or (
        request.args.get("select_all") == "true"
    )

    # If select_all=true but no explicit names posted, treat as all current
    if not names and select_all:
        names = []  # explicit empty list signals select-all branch below

    # Get total count of current files to compare with selected count
    with get_session() as s:
        total_current_files = s.query(PBFile).filter(PBFile.is_current == True).count()

    # Check if user selected ALL current files
    # Consider select_all=true with no names as "all" as well (JS may omit names)
    selected_all_current = select_all and (
        len(names) == total_current_files or len(names) == 0
    )

    if selected_all_current:
        # User selected ALL current files - prefer newest timestamped export zip
        cache_dir = Path(__file__).parent.parent / "cache"
        cache_dir.mkdir(exist_ok=True)  # Ensure cache directory exists

        # 1) Prefer the newest timestamped export zip: cache/<ts>/all_pb_files.zip
        latest_export: Optional[Path] = None
        try:
            for p in cache_dir.rglob("all_pb_files.zip"):
                # Only consider files under a subdirectory (timestamped)
                if p.parent == cache_dir:
                    continue
                if not p.is_file():
                    continue
                if (
                    latest_export is None
                    or p.stat().st_mtime > latest_export.stat().st_mtime
                ):
                    latest_export = p
        except Exception:
            latest_export = None
        if latest_export is not None:
            # Prefer serving the prebuilt ZIP directly; only consult DB if we must inject a link
            base_url = request.host_url.rstrip("/")
            ts_download = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
            dl_name = f"all_pb_files_{ts_download}.zip"
            if not use_permanent_link:
                if not _zip_has_permanent_link(latest_export):
                    return send_file(
                        latest_export, as_attachment=True, download_name=dl_name
                    )
            else:
                try:
                    import re

                    with zipfile.ZipFile(latest_export, "r") as zf:
                        if "_PERMANENT_DOWNLOAD_LINK.txt" in zf.namelist():
                            try:
                                txt = zf.read("_PERMANENT_DOWNLOAD_LINK.txt").decode(
                                    "utf-8", "ignore"
                                )
                            except Exception:
                                txt = ""
                            m = re.search(r"/download/snapshot/([0-9a-f]{16})", txt)
                            snapshot_id = m.group(1) if m else None
                            c = re.search(r"[?&]context=([0-9a-f]{16})", txt)
                            context_id = c.group(1) if c else None
                            resp = send_file(
                                latest_export,
                                as_attachment=True,
                                download_name=dl_name,
                            )
                            if snapshot_id:
                                resp.headers["X-Download-Snapshot-ID"] = snapshot_id
                                resp.headers["X-Download-Snapshot-URL"] = _snapshot_external_url(
                                    snapshot_id, context_id
                                )
                            return resp
                except Exception:
                    pass

            # If the prebuilt doesn't have a link (legacy zip), we need the current set
            all_file_pairs = get_all_current_file_paths()
            if not all_file_pairs:
                abort(404, description="No current files found")
            if use_permanent_link:
                try:
                    from .services.snapshot_service import create_download_snapshot

                    snapshot_id = create_download_snapshot(
                        file_pairs=all_file_pairs, download_name=dl_name
                    )
                    context_id = _create_snapshot_context(
                        snapshot_id=snapshot_id,
                        download_name=dl_name,
                        filters=filter_context,
                    )
                    mem = _add_link_to_existing_zip(
                        latest_export,
                        snapshot_id,
                        dl_name,
                        base_url,
                        filters=filter_context,
                        context_id=context_id,
                    )
                    response = send_file(
                        mem,
                        as_attachment=True,
                        download_name=dl_name,
                        mimetype="application/zip",
                    )
                    response.headers["X-Download-Snapshot-ID"] = snapshot_id
                    response.headers["X-Download-Snapshot-URL"] = _snapshot_external_url(
                        snapshot_id, context_id
                    )
                    return response
                except Exception:
                    return send_file(
                        latest_export, as_attachment=True, download_name=dl_name
                    )

        # 2) No timestamped export found; build a fresh timestamped export now
        all_file_pairs = get_all_current_file_paths()
        if not all_file_pairs:
            abort(404, description="No current files found")
        ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
        out_dir = cache_dir / ts
        try:
            out_dir.mkdir(parents=True, exist_ok=True)
        except Exception:
            pass
        out_zip = out_dir / "all_pb_files.zip"
        with zipfile.ZipFile(out_zip, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            for file_name, file_path in all_file_pairs:
                zf.write(file_path, arcname=file_name)
        ts_download = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        dl_name = f"all_pb_files_{ts_download}.zip"
        if not use_permanent_link:
            return send_file(out_zip, as_attachment=True, download_name=dl_name)
        # Add link file to streamed response (cached zip on disk remains unchanged)
        try:
            from .services.snapshot_service import create_download_snapshot

            base_url = request.host_url.rstrip("/")
            snapshot_id = create_download_snapshot(
                file_pairs=all_file_pairs, download_name=dl_name
            )
            context_id = _create_snapshot_context(
                snapshot_id=snapshot_id,
                download_name=dl_name,
                filters=filter_context,
            )
            mem = _add_link_to_existing_zip(
                out_zip,
                snapshot_id,
                dl_name,
                base_url,
                filters=filter_context,
                context_id=context_id,
            )
            response = send_file(
                mem,
                as_attachment=True,
                download_name=dl_name,
                mimetype="application/zip",
            )
            response.headers["X-Download-Snapshot-ID"] = snapshot_id
            response.headers["X-Download-Snapshot-URL"] = _snapshot_external_url(
                snapshot_id, context_id
            )
            return response
        except Exception:
            return send_file(out_zip, as_attachment=True, download_name=dl_name)

    # Original logic for individual file selection
    files = []
    for name in names:
        # basic safety: no directory traversal and must be .pb
        if "/" in name or ".." in name or not name.endswith(".pb"):
            continue
        p = get_current_file_path(name)
        if p and p.exists() and p.is_file():
            files.append(p)
    if not files:
        abort(404, description="Selected files not found")

    # If only one file selected, serve it directly with no snapshot link
    if len(files) == 1:
        return send_file(files[0], as_attachment=True)

    # Build multi-file download with embedded permanent link
    file_pairs = [(p.name, p) for p in files]
    stamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    filename = f"pb_selected_{len(files)}_{stamp}.zip"
    if not use_permanent_link:
        memory_file = io.BytesIO()
        with zipfile.ZipFile(memory_file, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
            for arcname, path in file_pairs:
                zf.write(path, arcname=arcname)
        memory_file.seek(0)
        return send_file(
            memory_file,
            as_attachment=True,
            download_name=filename,
            mimetype="application/zip",
        )
    base_url = request.host_url.rstrip("/")
    mem, _snapshot_id, _context_id = _create_download_with_link(
        file_pairs=file_pairs,
        download_name=filename,
        base_url=base_url,
        filters=filter_context,
    )
    response = send_file(
        mem, as_attachment=True, download_name=filename, mimetype="application/zip"
    )
    try:
        response.headers["X-Download-Snapshot-ID"] = _snapshot_id
        response.headers["X-Download-Snapshot-URL"] = _snapshot_external_url(
            _snapshot_id, _context_id
        )
    except Exception:
        pass
    return response

    # No public API endpoints; JSON routes removed


@bp.post("/download-selected/start")
def download_selected_start():
    """Kick off a background zipping job and return a token to poll progress.
    Accepts same form data as /download-selected (files=..., select_all=true|false).
    """
    use_permanent_link = _wants_permanent_link()
    _cleanup_old_jobs()
    names = request.form.getlist("files")
    if names:
        names = list(set(names))
        
    # Allow select_all via form or query string for robustness
    select_all = (request.form.get("select_all") == "true") or (
        request.args.get("select_all") == "true"
    )
    # Optional exclude-mode: select_all=true with a small list of files to exclude
    excludes = set(request.form.getlist("exclude"))

    # Parse filter args from form (since we are POSTing)
    filter_context = _parse_filter_context(request.form)

    query = filter_context.get("search")
    country = filter_context.get("country")
    city = filter_context.get("city")
    year = filter_context.get("year")
    votes_min = filter_context.get("votes_min")
    votes_max = filter_context.get("votes_max")
    projects_min = filter_context.get("projects_min")
    projects_max = filter_context.get("projects_max")
    len_min = filter_context.get("len_min")
    len_max = filter_context.get("len_max")
    vote_type = filter_context.get("type")
    rule = filter_context.get("rule")
    exclude_fully = bool(filter_context.get("exclude_fully"))
    exclude_experimental = bool(filter_context.get("exclude_experimental"))
    require_geo = bool(filter_context.get("require_geo"))
    require_beneficiaries = bool(filter_context.get("require_beneficiaries"))
    require_category = bool(filter_context.get("require_category"))
    require_new = bool(filter_context.get("require_new"))

    has_filters = _has_active_filter_context(filter_context)

    # If select_all is not set and no explicit names provided, reject.
    # Allow select_all=true to proceed even when names list is empty ("all" or exclude-mode).
    if not select_all and not names:
        return jsonify({"ok": False, "error": "No files selected"}), 400

    # Total current files to verify select_all scenario
    with get_session() as s:
        total_current_files = s.query(PBFile).filter(PBFile.is_current == True).count()

    # Consider it a true "all current" request when select_all is set with no excludes
    # and either all names were provided or names list is empty (client opted not to send large body).
    selected_all_current = (
        select_all
        and not excludes
        and not has_filters
        and (len(names) == total_current_files or len(names) == 0)
    )

    file_pairs: List[Tuple[str, Path]] = []
    file_ids_for_snapshot: List[int] = []
    reuse_path: Optional[Path] = None
    download_name = "pb_selected.zip"

    if selected_all_current:
        # Prefer the newest timestamped export zip under cache/<ts>/all_pb_files.zip
        cache_dir = Path(__file__).parent.parent / "cache"
        cache_dir.mkdir(exist_ok=True)
        # 1) Try newest timestamped export first
        latest_export: Optional[Path] = None
        try:
            for p in cache_dir.rglob("all_pb_files.zip"):
                if p.parent == cache_dir:
                    continue  # skip canonical root file
                if not p.is_file():
                    continue
                if (
                    latest_export is None
                    or p.stat().st_mtime > latest_export.stat().st_mtime
                ):
                    latest_export = p
        except Exception:
            latest_export = None
        if latest_export is not None:
            if use_permanent_link or not _zip_has_permanent_link(latest_export):
                reuse_path = latest_export
        else:
            # 2) Build on the fly (do not use root-level canonical cache)
            all_file_pairs = get_all_current_file_paths()
            if not all_file_pairs:
                return jsonify({"ok": False, "error": "No current files found"}), 404
            file_pairs = [(name, path) for name, path in all_file_pairs]
        # Use current timestamp in the suggested download name for the 'all' download
        download_name = (
            f"all_pb_files_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.zip"
        )
    elif select_all and has_filters:
        # Filtered select all
        file_pairs = _get_filtered_file_paths(
            query=query, country=country, city=city, year=year,
            votes_min=votes_min, votes_max=votes_max,
            projects_min=projects_min, projects_max=projects_max,
            len_min=len_min, len_max=len_max,
            vote_type=vote_type,
            rule=rule,
            exclude_fully=exclude_fully,
            exclude_experimental=exclude_experimental,
            require_geo=require_geo,
            require_beneficiaries=require_beneficiaries,
            require_category=require_category,
            require_new=require_new,
        )
        # Apply excludes if any
        if excludes:
            file_pairs = [fp for fp in file_pairs if fp[0] not in excludes]
            
        if not file_pairs:
             return jsonify({"ok": False, "error": "No files found matching filters"}), 404
             
        # Get IDs for snapshot
        try:
            with get_session() as s:
                names = [name for (name, _p) in file_pairs]
                rows = (
                    s.query(PBFile.file_name, PBFile.id)
                    .filter(PBFile.is_current == True)
                    .filter(PBFile.file_name.in_(names))
                    .all()
                )
                name_to_id = {fn: int(fid) for fn, fid in rows}
                file_ids_for_snapshot = [
                    name_to_id.get(n)
                    for n in names
                    if name_to_id.get(n) is not None
                ]
        except Exception:
            file_ids_for_snapshot = []
            
        stamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        download_name = f"pb_selected_{len(file_pairs)}_{stamp}.zip"
    else:
        # Either: exclude-mode (select all minus excludes) OR explicit list of names
        if select_all and excludes:
            # Build from all current minus excluded names
            all_file_pairs = get_all_current_file_paths()
            # Only keep those whose arcname is NOT excluded
            file_pairs = [
                (name, path) for (name, path) in all_file_pairs if name not in excludes
            ]
            if not file_pairs:
                return (
                    jsonify(
                        {"ok": False, "error": "No files remaining after exclusions"}
                    ),
                    404,
                )
            # Capture PBFile IDs for included names
            try:
                with get_session() as s:
                    names = [name for (name, _p) in file_pairs]
                    rows = (
                        s.query(PBFile.file_name, PBFile.id)
                        .filter(PBFile.is_current == True)  # noqa: E712
                        .filter(PBFile.file_name.in_(names))
                        .all()
                    )
                    name_to_id = {fn: int(fid) for fn, fid in rows}
                    file_ids_for_snapshot = [
                        name_to_id.get(n)
                        for n in names
                        if name_to_id.get(n) is not None
                    ]
            except Exception:
                file_ids_for_snapshot = []
            # If only one file will be downloaded, do not create a snapshot link
            if len(file_pairs) == 1:
                file_ids_for_snapshot = []
            stamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
            download_name = f"pb_selected_{len(file_pairs)}_{stamp}.zip"
        else:
            # Individual file selection from provided names
            for name in names:
                if "/" in name or ".." in name or not name.endswith(".pb"):
                    continue
                p = get_current_file_path(name)
                if p and p.exists() and p.is_file():
                    file_pairs.append((name, p))
            if not file_pairs:
                return jsonify({"ok": False, "error": "Selected files not found"}), 404
            # Capture PBFile IDs for selected names
            try:
                with get_session() as s:
                    rows = (
                        s.query(PBFile.file_name, PBFile.id)
                        .filter(PBFile.is_current == True)  # noqa: E712
                        .filter(PBFile.file_name.in_(names))
                        .all()
                    )
                    name_to_id = {fn: int(fid) for fn, fid in rows}
                    # Preserve the order of file_pairs
                    file_ids_for_snapshot = [
                        name_to_id.get(n)
                        for (n, _p) in file_pairs
                        if name_to_id.get(n) is not None
                    ]
            except Exception:
                file_ids_for_snapshot = []
            # If only one file will be downloaded, do not create a snapshot link
            if len(file_pairs) == 1:
                file_ids_for_snapshot = []
        stamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        download_name = f"pb_selected_{len(file_pairs)}_{stamp}.zip"

    if not use_permanent_link:
        file_ids_for_snapshot = []

    if len(file_pairs) == 1 and reuse_path is None:
        arcname, path = file_pairs[0]
        download_name = arcname
        mime_type = mimetypes.guess_type(download_name)[0] or "application/octet-stream"
        token = uuid.uuid4().hex
        progress_payload = {
            "token": token,
            "total": 1,
            "current": 1,
            "percent": 100,
            "status": "ready",
            "current_name": arcname,
            "done": True,
            "error": None,
            "download_name": download_name,
            "artifact_type": "file",
            "file_path": str(path),
            "mime_type": mime_type,
            "file_ids": [],
            "filter_context": filter_context,
        }
        _write_progress(token, progress_payload)
        with _ZIP_JOBS_LOCK:
            _ZIP_JOBS[token] = {
                "file_path": str(path),
                "download_name": download_name,
                "artifact_type": "file",
                "mime_type": mime_type,
                "filter_context": filter_context,
            }
        response = jsonify(
            {
                "ok": True,
                "token": token,
                "progress_url": url_for("main.download_selected_progress", token=token),
                "file_url": url_for("main.download_selected_file", token=token),
            }
        )
        response.headers["X-Download-Reuse-Cache"] = "false"
        return response

    token = uuid.uuid4().hex
    # Record initial state
    _write_progress(
        token,
        {
            "token": token,
            "total": len(file_pairs),
            "current": 0,
            "percent": 0,
            "status": "queued",
            "current_name": None,
            "done": False,
            "error": None,
            "download_name": download_name,
            "artifact_type": "zip",
            "mime_type": "application/zip",
            "file_ids": file_ids_for_snapshot,
            "filter_context": filter_context,
        },
    )

    # Start background worker
    t = threading.Thread(
        target=_build_zip_in_background,
        args=(
            token,
            file_pairs,
            download_name,
            reuse_path,
            file_ids_for_snapshot,
            filter_context,
        ),
        daemon=True,
    )
    t.start()

    response = jsonify(
        {
            "ok": True,
            "token": token,
            "progress_url": url_for("main.download_selected_progress", token=token),
            "file_url": url_for("main.download_selected_file", token=token),
        }
    )
    response.headers["X-Download-Reuse-Cache"] = (
        "true" if reuse_path is not None else "false"
    )
    return response


@bp.errorhandler(RequestEntityTooLarge)
def handle_large_request(e):
    """Allow initiating large download jobs without requiring a large POST body.

    If the client hits MAX_CONTENT_LENGTH while posting many filenames for
    /download-selected/start, they can pass select_all=true in the query string
    to indicate intention to download all current files. We then kick off the
    same background job as if select all was chosen, without reading the body.
    """
    # Only handle for the specific endpoint
    if request.path.rstrip("/") == "/download-selected/start":
        select_all = (request.args.get("select_all") or "").lower() in {
            "1",
            "true",
            "yes",
        }
        if select_all:
            # Mirror the select-all branch from download_selected_start
            _cleanup_old_jobs()
            # Determine total current file count for progress without scanning filesystem
            try:
                with get_session() as s:
                    total_current_files = (
                        s.query(PBFile)
                        .filter(PBFile.is_current == True)
                        .count()  # noqa: E712
                    )
            except Exception:
                total_current_files = 0
            if total_current_files == 0:
                return jsonify({"ok": False, "error": "No current files found"}), 404
            # Use or refresh cache
            cache_dir = Path(__file__).parent.parent / "cache"
            cache_dir.mkdir(exist_ok=True)
            # First, prefer newest timestamped export
            latest_export: Optional[Path] = None
            try:
                for p in cache_dir.rglob("all_pb_files.zip"):
                    if p.parent == cache_dir:
                        continue
                    if not p.is_file():
                        continue
                    if (
                        latest_export is None
                        or p.stat().st_mtime > latest_export.stat().st_mtime
                    ):
                        latest_export = p
            except Exception:
                latest_export = None
            token = uuid.uuid4().hex
            download_name = (
                f"all_pb_files_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.zip"
            )
            if latest_export is not None:
                _write_progress(
                    token,
                    {
                        "token": token,
                        "total": int(total_current_files),
                        "current": int(total_current_files),
                        "percent": 100,
                        "status": "ready",
                        "current_name": None,
                        "done": True,
                        "error": None,
                        "download_name": download_name,
                        "artifact_type": "zip",
                        "mime_type": "application/zip",
                        "file_path": str(latest_export),
                        "file_ids": [],
                    },
                )
                with _ZIP_JOBS_LOCK:
                    _ZIP_JOBS[token] = {
                        "file_path": str(latest_export),
                        "download_name": download_name,
                        "artifact_type": "zip",
                        "mime_type": "application/zip",
                        "file_ids": [],
                    }
            else:
                # No timestamped export found; queue a fresh build (no canonical cache fallback)
                _write_progress(
                    token,
                    {
                        "token": token,
                        "total": int(total_current_files),
                        "current": 0,
                        "percent": 0,
                        "status": "queued",
                        "current_name": None,
                        "done": False,
                        "error": None,
                        "download_name": download_name,
                        "artifact_type": "zip",
                        "mime_type": "application/zip",
                        "file_ids": [],
                        "filter_context": {},
                    },
                )
                with _ZIP_JOBS_LOCK:
                    _ZIP_JOBS[token] = {
                        "file_path": None,
                        "download_name": download_name,
                        "artifact_type": "zip",
                        "mime_type": "application/zip",
                        "file_ids": [],
                        "filter_context": {},
                    }
                # Start background builder to create the all-files zip
                all_file_pairs = get_all_current_file_paths()
                if not all_file_pairs:
                    return (
                        jsonify({"ok": False, "error": "No current files found"}),
                        404,
                    )
                t = threading.Thread(
                    target=_build_zip_in_background,
                    args=(
                        token,
                        [(name, path) for name, path in all_file_pairs],
                        download_name,
                        None,
                        None,
                        {},
                    ),
                    daemon=True,
                )
                t.start()
            response = jsonify(
                {
                    "ok": True,
                    "token": token,
                    "progress_url": url_for(
                        "main.download_selected_progress", token=token
                    ),
                    "file_url": url_for("main.download_selected_file", token=token),
                }
            )
            response.headers["X-Download-Reuse-Cache"] = (
                "true" if latest_export is not None else "false"
            )
            return response
    # Default: return the standard 413 JSON for API clients
    if request.headers.get("X-Requested-With") == "fetch":
        return jsonify({"ok": False, "error": "Request too large"}), 413
    return ("Request Entity Too Large", 413)


@bp.get("/download-selected/progress/<token>")
def download_selected_progress(token: str):
    data = _read_progress(token)
    if not data:
        return jsonify({"ok": False, "error": "Not found"}), 404
    return jsonify({"ok": True, **data})


@bp.get("/download-selected/file/<token>")
def download_selected_file(token: str):
    # Ready when progress says done and file exists
    data = _read_progress(token)
    if not data or not data.get("done"):
        abort(404)
    # Prefer registered path (background worker sets it)
    job_data = None
    with _ZIP_JOBS_LOCK:
        job_data = _ZIP_JOBS.get(token)
    download_name = (
        data.get("download_name")
        or (job_data or {}).get("download_name")
        or "pb_selected.zip"
    )
    # Attempt to retrieve captured PBFile IDs for deterministic snapshot
    captured_ids: List[int] = []
    try:
        ids_from_job = (job_data or {}).get("file_ids") or data.get("file_ids") or []
        if isinstance(ids_from_job, list):
            captured_ids = [int(x) for x in ids_from_job if x is not None]
    except Exception:
        captured_ids = []
    filter_context = (job_data or {}).get("filter_context") or data.get("filter_context") or {}
    artifact_type = (
        (job_data or {}).get("artifact_type") or data.get("artifact_type") or "zip"
    )
    mime_type = (
        (job_data or {}).get("mime_type")
        or data.get("mime_type")
        or ("application/zip" if artifact_type == "zip" else None)
    )
    file_path_str = (job_data or {}).get("file_path") or data.get("file_path")
    file_path: Optional[Path] = Path(file_path_str) if file_path_str else None
    if artifact_type == "zip" and (file_path is None or not file_path.exists()):
        # fallback to token zip
        p = _zip_jobs_dir() / f"{token}.zip"
        if p.exists():
            file_path = p
    if not file_path or not file_path.exists():
        abort(404)
    if artifact_type == "file":
        fallback_name = Path(file_path).name
        if not download_name:
            download_name = fallback_name
        guessed_mime = mime_type or mimetypes.guess_type(download_name)[0]
        return send_file(
            file_path,
            as_attachment=True,
            download_name=download_name or fallback_name,
            mimetype=guessed_mime or "application/octet-stream",
        )
    # If the ZIP already contains a link file, serve it directly and set headers
    try:
        import re
        import zipfile

        with zipfile.ZipFile(file_path, "r") as zf:
            if "_PERMANENT_DOWNLOAD_LINK.txt" in zf.namelist():
                try:
                    txt = zf.read("_PERMANENT_DOWNLOAD_LINK.txt").decode(
                        "utf-8", "ignore"
                    )
                except Exception:
                    txt = ""
                m = re.search(r"/download/snapshot/([0-9a-f]{16})", txt)
                snapshot_id = m.group(1) if m else None
                c = re.search(r"[?&]context=([0-9a-f]{16})", txt)
                context_id = c.group(1) if c else None
                resp = send_file(
                    file_path,
                    as_attachment=True,
                    download_name=download_name,
                )
                if snapshot_id:
                    resp.headers["X-Download-Snapshot-ID"] = snapshot_id
                    resp.headers["X-Download-Snapshot-URL"] = _snapshot_external_url(
                        snapshot_id, context_id
                    )
                return resp
    except Exception:
        pass

    # If we have captured IDs (legacy/no-link case), create a snapshot and inject link file into the ZIP on the fly
    if captured_ids:
        try:
            from .services.snapshot_service import add_link_to_existing_zip as _add_link
            from .services.snapshot_service import (
                create_download_snapshot_from_ids as _create_snapshot_from_ids,
            )

            base_url = request.host_url.rstrip("/")
            # Legacy zip without link: inject into memory
            snapshot_id = _create_snapshot_from_ids(captured_ids, download_name)
            context_id = _create_snapshot_context(
                snapshot_id=snapshot_id,
                download_name=download_name,
                filters=filter_context,
            )
            mem = _add_link(
                file_path,
                snapshot_id,
                download_name,
                base_url,
                filters=filter_context,
                context_id=context_id,
            )
            response = send_file(
                mem,
                as_attachment=True,
                download_name=download_name,
                mimetype="application/zip",
            )
            response.headers["X-Download-Snapshot-ID"] = snapshot_id
            response.headers["X-Download-Snapshot-URL"] = _snapshot_external_url(
                snapshot_id, context_id
            )
            return response
        except Exception:
            # Fall back to serving the raw ZIP if snapshot injection fails
            return send_file(file_path, as_attachment=True, download_name=download_name)
    # No captured IDs; serve raw ZIP
    return send_file(file_path, as_attachment=True, download_name=download_name)


@bp.get("/download/snapshot/<snapshot_id>")
def download_snapshot(snapshot_id: str):
    """Serve a permanent, version-stable download by snapshot ID.

    The snapshot maps to exact PBFile record IDs captured at creation time,
    ensuring the same versions are downloaded even after updates.
    """
    token = (snapshot_id or "").strip().lower()
    context_id = (request.args.get("context") or "").strip().lower() or None
    # Validate token format (deterministic 16 hex chars). Return 400 for invalid format.
    if not re.fullmatch(r"[0-9a-f]{16}", token):
        abort(400, description="Invalid snapshot link format.")
    if context_id and not re.fullmatch(r"[0-9a-f]{16}", context_id):
        abort(400, description="Invalid snapshot context format.")
    return _serve_snapshot_download(token, context_id=context_id)


def _order_columns(all_keys: List[str], preferred_order: List[str]) -> List[str]:
    seen = set()
    cols: List[str] = []
    for k in preferred_order:
        if k in all_keys and k not in seen:
            cols.append(k)
            seen.add(k)
    for k in sorted(all_keys):
        if k not in seen:
            cols.append(k)
            seen.add(k)
    return cols


def _load_checker_validation_payload(
    row: PBFile,
    cache_row: Optional[CheckerValidationCache],
) -> Optional[Dict[str, Any]]:
    if cache_row is None or cache_row.file_mtime != row.file_mtime:
        return None
    file_path = Path(row.path)
    if not file_path.exists() or not file_path.is_file():
        return None
    try:
        data = json.loads(cache_row.validation_json)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _is_safe_pb_record_path(path: Path) -> bool:
    return _is_safe_regular_file(path, _pb_folder()) or _is_safe_regular_file(
        path, _pb_depreciated_folder()
    )


def _format_version_datetime(value: Optional[datetime]) -> str:
    if not value:
        return "unknown"
    return value.strftime("%d/%m/%Y %H:%M UTC")


def _build_file_version_history(
    s, current_row: PBFile, selected_version: Optional[int] = None
) -> Dict[str, Any]:
    versions = [current_row]
    seen_ids = {current_row.id}
    next_id = current_row.supersedes_id

    while next_id:
        prev = s.query(PBFile).filter(PBFile.id == next_id).one_or_none()
        if prev is None or prev.id in seen_ids:
            break
        versions.append(prev)
        seen_ids.add(prev.id)
        next_id = prev.supersedes_id

    related_filters = [PBFile.file_name == current_row.file_name]
    if current_row.webpage_name:
        related_filters.append(PBFile.webpage_name == current_row.webpage_name)
    if related_filters:
        from sqlalchemy import or_

        related_rows = (
            s.query(PBFile)
            .filter(or_(*related_filters))
            .order_by(PBFile.ingested_at.asc(), PBFile.id.asc())
            .all()
        )
        for row in related_rows:
            if row.id in seen_ids:
                continue
            versions.append(row)
            seen_ids.add(row.id)

    versions = list(reversed(versions))
    versions.sort(
        key=lambda row: (
            row.ingested_at or datetime.min,
            row.id or 0,
        )
    )
    rows: List[Dict[str, Any]] = []
    current_version = len(versions)
    selected_record = current_row
    selected_version_number = current_version

    for idx, rec in enumerate(versions, start=1):
        next_rec = versions[idx] if idx < len(versions) else None
        valid_from = rec.ingested_at
        valid_to = next_rec.ingested_at if next_rec else None
        is_current = rec.id == current_row.id
        is_shown = bool(selected_version == idx) if selected_version else is_current
        if is_current:
            current_version = idx
        if is_shown:
            selected_record = rec
            selected_version_number = idx
        rows.append(
            {
                "version": idx,
                "id": rec.id,
                "file_name": rec.file_name,
                "is_current": is_current,
                "is_shown": is_shown,
                "valid_from": _format_version_datetime(valid_from),
                "valid_to": _format_version_datetime(valid_to) if valid_to else "now",
                "inline_label": (
                    f"since {_format_version_datetime(valid_from)}"
                    if is_current
                    else f"until {_format_version_datetime(valid_to)}"
                ),
                "ingested_at": _format_version_datetime(rec.ingested_at),
                "file_mtime": _format_version_datetime(rec.file_mtime),
                "num_projects": rec.num_projects,
                "num_votes": rec.num_votes,
                "quality": rec.quality,
            }
        )

    if selected_version and not any(row["version"] == selected_version for row in rows):
        abort(404)

    selected_row = rows[selected_version_number - 1] if rows else None
    return {
        "current_version": current_version,
        "selected_version": selected_version_number,
        "total_versions": len(rows),
        "rows": list(reversed(rows)),
        "selected": selected_row,
        "selected_record": selected_record,
    }


@bp.route("/preview/<path:filename>")
def preview_file(filename: str):
    # Validate and locate file
    if not _is_safe_filename(filename):
        abort(400, description="Invalid filename")
    requested_version_raw = (request.args.get("version") or "").strip()
    requested_version: Optional[int] = None
    if requested_version_raw:
        try:
            requested_version = int(requested_version_raw)
        except ValueError:
            abort(400, description="Invalid version")
        if requested_version < 1:
            abort(400, description="Invalid version")

    with get_session() as s:
        current_row = (
            s.query(PBFile)
            .filter(PBFile.file_name == filename, PBFile.is_current == True)  # noqa: E712
            .one_or_none()
        )
        if current_row is None:
            abort(404)
        version_history = _build_file_version_history(s, current_row, requested_version)
        file_row = version_history["selected_record"]
        cache_row = (
            s.query(CheckerValidationCache)
            .filter(CheckerValidationCache.file_id == file_row.id)
            .one_or_none()
        )
        path = Path(file_row.path)
        checker_validation = _load_checker_validation_payload(file_row, cache_row)
        rule_catalog = _rule_catalog_with_status(s, file_row)
    if not _is_safe_pb_record_path(path):
        abort(404)
    VOTES_PREVIEW_LIMIT = 200
    try:
        meta, projects, votes, votes_in_projects, scores_in_projects = (
            parse_pb_file_preview(path, vote_limit=VOTES_PREVIEW_LIMIT)
        )
    except Exception as e:
        abort(400, description=f"Failed to parse file: {e}")

    # Prepare META as list of (key, value) sorted with some preferred keys on top
    # Ensure comments are split using the same logic as elsewhere (#n: ...)
    meta_processed: Dict[str, Any] = dict(meta)
    try:
        _comments = _parse_comments_from_meta(meta)
        if _comments:
            meta_processed["comment"] = [
                f"#{i+1}: {txt}" for i, txt in enumerate(_comments)
            ]
    except Exception:
        # Fallback: leave original comment value as-is
        pass
    meta_items = list(meta_processed.items())
    preferred_meta = [
        "country",
        "unit",
        "city",
        "district",
        "subunit",
        "instance",
        "year",
        "date_begin",
        "date_end",
        "budget",
        "currency",
        "num_projects",
        "num_votes",
        "vote_type",
        "rule",
        "description",
        "comment",
    ]
    # Sort with preferred keys first (in that order), then the rest alphabetically
    meta_order_map = {k: i for i, k in enumerate(preferred_meta)}
    meta_items.sort(
        key=lambda kv: (
            kv[0] not in meta_order_map,
            meta_order_map.get(kv[0], 9999),
            kv[0],
        )
    )

    # Prepare PROJECTS table
    project_rows: List[Dict[str, Any]] = []
    project_keys_set = set()
    for pid, row in projects.items():
        # ensure project_id exists in row
        r = dict(row)
        r.setdefault("project_id", pid)
        project_rows.append(r)
        project_keys_set.update(r.keys())
    preferred_project_cols = [
        "project_id",
        "name",
        "title",
        "cost",
        "score",
        "votes",
        "selected",
        "category",
        "district",
        "description",
    ]
    project_columns = _order_columns(list(project_keys_set), preferred_project_cols)

    # Prepare VOTES table (may be large)
    vote_rows: List[Dict[str, Any]] = []
    vote_keys_set = set(["voter_id"])  # we include voter_id explicitly
    for vid, row in votes.items():
        r = {"voter_id": vid}
        r.update(row)
        vote_rows.append(r)
        vote_keys_set.update(r.keys())
    # The 'vote' field is included in preferred_vote_cols and vote_columns,
    # and will be shown in the preview table. It is a list of project IDs if present.
    preferred_vote_cols = [
        "voter_id",
        "vote",
        "ranking",
        "points",
        "weight",
        "age",
        "gender",
        "district",
    ]
    vote_columns = _order_columns(list(vote_keys_set), preferred_vote_cols)

    # Only the rendered prefix is parsed; the indexed file record provides the
    # full count without making every preview request scan the complete dataset.
    total_votes_count = max(int(file_row.num_votes or 0), len(vote_rows))
    votes_preview = vote_rows
    votes_truncated = total_votes_count > VOTES_PREVIEW_LIMIT

    # Basic counts for header
    counts = {
        "projects": len(project_rows),
        "votes": total_votes_count,
    }
    preview_title = (
        ((file_row.webpage_name or "").strip().replace("_", " "))
        or Path(filename).stem.replace("_", " ")
    )

    checker_internal_status = (
        cache_row.checker_status if checker_validation and cache_row is not None else None
    )
    checker_status = checker_public_status(checker_internal_status)
    current_checker_version = None
    try:
        current_checker_version = _get_checker_version()
    except Exception:
        current_checker_version = None
    checked_checker_version = (
        cache_row.checker_version if checker_validation and cache_row else None
    )
    checker_counts = (
        count_issues(checker_validation)
        if checker_validation
        else {"errors": 0, "warnings": 0}
    )
    checker_info = {
        "status": checker_status,
        "status_label": checker_public_label(checker_status),
        "version": checked_checker_version,
        "checked_version": checked_checker_version,
        "current_version": current_checker_version,
        "version_matches_current": bool(
            checked_checker_version
            and current_checker_version
            and checked_checker_version == current_checker_version
        ),
        "checked_at": (
            cache_row.checked_at.strftime("%d/%m/%Y")
            if checker_validation and cache_row and cache_row.checked_at
            else None
        ),
        "summary": (
            format_validation_summary(checker_validation)
            if checker_validation
            else "Not checked"
        ),
        "explanation": checker_public_explanation(
            checker_status,
            error_count=checker_counts["errors"],
            warning_count=checker_counts["warnings"],
        ),
        "error_count": checker_counts["errors"],
        "warning_count": checker_counts["warnings"],
        "errors": (
            normalize_issue_groups(checker_validation.get("errors"))
            if checker_validation
            else []
        ),
        "warnings": (
            normalize_issue_groups(checker_validation.get("warnings"))
            if checker_validation
            else []
        ),
        "error_message": (
            str(checker_validation.get("error_message") or "").strip()
            if checker_validation
            else ""
        ),
        "has_result": bool(checker_validation),
    }

    return render_template(
        "preview.html",
        filename=filename,
        preview_title=preview_title,
        meta_items=meta_items,
        project_columns=project_columns,
        project_rows=project_rows,
        vote_columns=vote_columns,
        votes_preview=votes_preview,
        votes_truncated=votes_truncated,
        total_votes_count=total_votes_count,
        votes_in_projects=votes_in_projects,
        scores_in_projects=scores_in_projects,
        counts=counts,
        checker=checker_info,
        version_history=version_history,
        rule_catalog=rule_catalog,
    )


def _rule_catalog_with_status(session, pb_file: PBFile) -> list[dict[str, Any]]:
    catalog = supported_rule_catalog(pb_file.rule_raw)
    cached_rules = {
        rule
        for (rule,) in (
            session.query(PBRuleComparison.alternative_rule)
            .filter(
                PBRuleComparison.file_id == pb_file.id,
                PBRuleComparison.engine_version == RULE_ENGINE_VERSION,
                PBRuleComparison.file_mtime == pb_file.file_mtime,
            )
            .all()
        )
    }
    jobs = {
        job.alternative_rule: job
        for job in (
            session.query(PBRuleComparisonJob)
            .filter(
                PBRuleComparisonJob.file_id == pb_file.id,
                PBRuleComparisonJob.engine_version == RULE_ENGINE_VERSION,
                PBRuleComparisonJob.file_mtime == pb_file.file_mtime,
            )
            .all()
        )
    }
    for rule in catalog:
        rule_id = rule["id"]
        if rule.get("same_as_recorded"):
            status = "recorded"
        elif rule_id in cached_rules:
            status = "ready"
        elif rule_id in jobs:
            status = jobs[rule_id].status
        else:
            status = "not_requested"
        rule["status"] = status
    return catalog


@bp.get("/preview/<path:filename>/rule-comparison-status")
def preview_rule_comparison_status(filename: str):
    """Return cache/queue status for every alternative without enqueuing work."""
    if not _is_safe_filename(filename):
        abort(400, description="Invalid filename")
    with get_session() as session:
        pb_file = (
            session.query(PBFile)
            .filter(PBFile.file_name == filename, PBFile.is_current == True)  # noqa: E712
            .one_or_none()
        )
        if pb_file is None:
            abort(404)
        catalog = _rule_catalog_with_status(session, pb_file)
    return jsonify(
        {
            "ok": True,
            "rules": {rule["id"]: rule["status"] for rule in catalog},
        }
    )


@bp.route("/preview/<path:filename>/rule-comparison", methods=["GET", "POST"])
@limiter.limit("3/hour", methods=["POST"])
def preview_rule_comparison(filename: str):
    if not _is_safe_filename(filename):
        abort(400, description="Invalid filename")

    alternative_rule = (
        request.args.get("rule") or "equalshares/add1-comparison"
    ).strip().lower()

    # A browser navigation should land on the comparison UI. Fetch requests
    # from that UI continue to receive the JSON API response below.
    if request.method == "GET" and request.headers.get("Sec-Fetch-Dest") == "document":
        return redirect(
            url_for("main.preview_file", filename=filename)
            + f"#comparison?rule={alternative_rule}"
        )

    with get_session() as session:
        pb_file = (
            session.query(PBFile)
            .filter(PBFile.file_name == filename, PBFile.is_current == True)
            .first()
        )
        if not pb_file:
            abort(404)

        blocker = recorded_rule_comparison_blocker(pb_file.rule_raw)
        if blocker:
            return jsonify(
                {
                    "ok": False,
                    "supported": False,
                    "recorded_rule_unknown": True,
                    "current_rule": pb_file.rule_raw or "unknown",
                    "alternative_rule": alternative_rule,
                    "message": blocker,
                }
            )

        if normalize_rule_id(pb_file.rule_raw) == alternative_rule:
            return jsonify(
                {
                    "ok": False,
                    "supported": False,
                    "same_rule": True,
                    "message": (
                        "Choose a different rule: the recorded outcome already "
                        "uses this rule."
                    ),
                }
            ), 400

        path = Path(pb_file.path)
        if not path.exists() or not path.is_file():
            abort(404)

        try:
            comparison = get_or_compute_rule_comparison(
                file_id=pb_file.id,
                filename=filename,
                file_path=path,
                file_mtime=pb_file.file_mtime,
                session=session,
                alternative_rule=alternative_rule,
                allow_development=True,
                allow_compute=False,
            )
        except Exception as e:
            return jsonify(
                {
                    "ok": False,
                    "supported": False,
                    "message": f"Failed to compute rule comparison: {e}",
                }
            ), 400

        if comparison.get("cache_pending"):
            job = find_rule_comparison_job(
                session=session,
                file_id=pb_file.id,
                alternative_rule=alternative_rule,
            )

            # Opening the comparison tab is an explicit request for this
            # result. Queue a cache miss automatically so the UI never ends in
            # a dead "not precomputed" state. Active jobs remain idempotent;
            # failed jobs still require the explicit retry button to avoid an
            # endless retry loop for unsupported or broken inputs.
            # Cache misses are durable background jobs. The request never
            # performs the expensive calculation itself; the resource-limited
            # worker processes jobs independently from the website.
            should_enqueue = (
                request.method == "POST"
                or job is None
                or job.file_mtime != pb_file.file_mtime
                or job.status == "complete"
            )
            if should_enqueue:
                capacity_message = queue_capacity_message(
                    session=session, file_id=pb_file.id
                )
                if capacity_message:
                    return jsonify(
                        {
                            "ok": False,
                            "supported": False,
                            "cache_pending": False,
                            "job_status": "busy",
                            "alternative_rule": alternative_rule,
                            "message": capacity_message,
                        }
                    ), 429
                job = enqueue_rule_comparison(
                    session=session,
                    pb_file=pb_file,
                    alternative_rule=alternative_rule,
                )
                return jsonify(job_payload(job)), 202
            if job is not None and job.file_mtime == pb_file.file_mtime:
                status = job_payload(job)
                return jsonify(status), 202 if status.get("cache_pending") else 200

    return jsonify(comparison)


@bp.route("/visualize/<path:filename>")
def visualize_file(filename: str):
    """Generate visualization page for a PB file with charts and plots."""
    # Validate and locate file
    if not _is_safe_filename(filename):
        abort(400, description="Invalid filename")
    
    # Get file info from database
    with get_session() as session:
        pb_file = (
            session.query(PBFile)
            .filter(PBFile.file_name == filename, PBFile.is_current == True)
            .first()
        )
        
        if not pb_file:
            abort(404)
        
        # Get path from DB record
        path = Path(pb_file.path)
        if not path.exists() or not path.is_file():
            abort(404)
        
        # Get or compute visualization data (with caching)
        try:
            viz_data = get_or_compute_visualization_data(
                file_id=pb_file.id,
                filename=filename,
                file_path=path,
                file_mtime=pb_file.file_mtime,
                session=session,
            )
        except Exception as e:
            abort(400, description=f"Failed to generate visualization: {e}")
    
    # Extract data from cached viz_data for template
    return render_template(
        "visualize.html",
        filename=viz_data.get("filename", filename),
        counts=viz_data.get("counts", {}),
        project_data=viz_data.get("project_data"),
        vote_data=viz_data.get("vote_data"),
        category_data=viz_data.get("category_data"),
        demographic_data=viz_data.get("demographic_data"),
        vote_length_data=viz_data.get("vote_length_data"),
        top_projects_data=viz_data.get("top_projects_data"),
        selection_data=viz_data.get("selection_data"),
        category_cost_data=viz_data.get("category_cost_data"),
        timeline_data=viz_data.get("timeline_data"),
        summary_stats=viz_data.get("summary_stats", {}),
        correlation_data=viz_data.get("correlation_data"),
        approval_histogram_data=viz_data.get("approval_histogram_data"),
        project_similarity_data=viz_data.get("project_similarity_data", []),
        project_categories=viz_data.get("project_categories", False),
        voter_demographics=viz_data.get("voter_demographics", False),
    )


@bp.route("/preview-snippet/<path:filename>")
def preview_snippet(filename: str):
    """Return a small, plain-text preview of the PB file (first N lines)."""
    if not _is_safe_filename(filename):
        abort(400, description="Invalid filename")
    path = get_current_file_path(filename)
    if not path or not path.exists() or not path.is_file():
        abort(404)

    # Number of lines to include; default 80, cap 400
    try:
        n = int(request.args.get("lines", "80"))
    except Exception:
        n = 80
    n = max(1, min(n, 400))

    try:
        with path.open("r", encoding="utf-8", newline="") as f:
            lines = []
            for i, line in enumerate(f, start=1):
                if i > n:
                    break
                lines.append(line.rstrip("\n"))
        text = "\n".join(lines)
    except Exception as e:
        abort(400, description=f"Failed to read file: {e}")

    return Response(text, mimetype="text/plain; charset=utf-8")
