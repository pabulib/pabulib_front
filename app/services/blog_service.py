from __future__ import annotations

import fcntl
import hashlib
import html
import os
import re
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import List, Optional


try:
    import markdown as _markdown_lib
except Exception:  # pragma: no cover
    _markdown_lib = None


_POSTS_DIR = Path(__file__).resolve().parent.parent / "blog_posts"
_FRONT_MATTER_DELIMITER = "---"
_BLOG_SOCIAL_IMAGE_STYLE_VERSION = "2026-04-17-3"


@dataclass(frozen=True)
class BlogPost:
    slug: str
    title: str
    author: str
    published_on: date
    summary: str
    tags: List[str]
    body_markdown: str
    body_html: str
    social_image_version: str
    source_path: Path
    is_draft: bool

    @property
    def edit_version(self) -> str:
        return f"{self.social_image_version}:{'draft' if self.is_draft else 'published'}"


class BlogPostEditConflict(ValueError):
    pass


def _slugify(value: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", (value or "").strip().lower()).strip("-")
    return slug or "post"


def _parse_date(raw_value: str, source_path: Path) -> date:
    try:
        return date.fromisoformat((raw_value or "").strip())
    except Exception as exc:
        raise ValueError(f"Invalid blog post date in {source_path.name}") from exc


def _parse_tags(raw_value: str) -> List[str]:
    if not raw_value:
        return []
    tags = [tag.strip() for tag in raw_value.split(",")]
    return [tag for tag in tags if tag]


def _strip_markdown(markdown_text: str) -> str:
    text = re.sub(r"`([^`]*)`", r"\1", markdown_text or "")
    text = re.sub(r"!\[[^\]]*\]\([^)]+\)", "", text)
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    text = re.sub(r"^[#>\-\*\d\.\s]+", "", text, flags=re.MULTILINE)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def _render_markdown(markdown_text: str) -> str:
    if _markdown_lib is None:
        paragraphs = [segment.strip() for segment in (markdown_text or "").split("\n\n")]
        safe_paragraphs = [f"<p>{html.escape(p)}</p>" for p in paragraphs if p]
        return "\n".join(safe_paragraphs)
    rendered = _markdown_lib.markdown(
        markdown_text,
        extensions=["extra", "sane_lists", "smarty"],
        output_format="html5",
    )
    # Resolve source-relative blog images for the site, feed, and newsletter.
    return re.sub(
        r'(<img\b[^>]*?\ssrc=")(?:\.\./){1,2}static/images/blog/',
        r'\1/static/images/blog/',
        rendered,
    )


def _parse_front_matter(raw_text: str, source_path: Path) -> tuple[dict, str]:
    if not raw_text.startswith(f"{_FRONT_MATTER_DELIMITER}\n"):
        raise ValueError(f"Blog post {source_path.name} is missing front matter")

    try:
        _, front_matter_text, body = raw_text.split(
            f"{_FRONT_MATTER_DELIMITER}\n", 2
        )
    except ValueError as exc:
        raise ValueError(
            f"Blog post {source_path.name} has invalid front matter formatting"
        ) from exc

    metadata = {}
    for line in front_matter_text.splitlines():
        if not line.strip():
            continue
        if ":" not in line:
            raise ValueError(
                f"Blog post {source_path.name} has invalid front matter line: {line}"
            )
        key, value = line.split(":", 1)
        metadata[key.strip().lower()] = value.strip()
    return metadata, body.strip()


def _parse_post(source_path: Path) -> BlogPost:
    raw_text = source_path.read_text(encoding="utf-8")
    return _parse_post_text(raw_text, source_path)


def _parse_post_text(raw_text: str, source_path: Path) -> BlogPost:
    metadata, body = _parse_front_matter(raw_text, source_path)

    title = metadata.get("title") or source_path.stem.replace("-", " ").title()
    slug = metadata.get("slug") or _slugify(title)
    author = metadata.get("author") or "Pabulib Team"
    published_on = _parse_date(metadata.get("date", ""), source_path)
    summary = metadata.get("summary") or _strip_markdown(body)[:180].rstrip()
    tags = _parse_tags(metadata.get("tags", ""))

    return BlogPost(
        slug=slug,
        title=title,
        author=author,
        published_on=published_on,
        summary=summary,
        tags=tags,
        body_markdown=body,
        body_html=_render_markdown(body),
        social_image_version=current_blog_social_image_version(raw_text),
        source_path=source_path,
        is_draft=source_path.parent.name == "drafts",
    )


def current_blog_social_image_version(seed: str = "") -> str:
    version_source = f"{_BLOG_SOCIAL_IMAGE_STYLE_VERSION}:{seed or ''}"
    return hashlib.sha1(version_source.encode("utf-8")).hexdigest()[:12]


def _post_paths(include_drafts: bool) -> List[Path]:
    paths = sorted(_POSTS_DIR.glob("*.md"))
    if include_drafts:
        paths += sorted((_POSTS_DIR / "drafts").glob("*.md"))
    return paths


def list_blog_posts(
    tag: Optional[str] = None, *, include_drafts: bool = False
) -> List[BlogPost]:
    posts = []
    for path in _post_paths(include_drafts):
        try:
            posts.append(_parse_post(path))
        except FileNotFoundError:
            # A post may have been moved between folders by an administrator.
            continue
    posts.sort(key=lambda post: (post.published_on, post.slug), reverse=True)

    if tag:
        desired = tag.strip().lower()
        posts = [
            post for post in posts if any(existing.lower() == desired for existing in post.tags)
        ]

    return posts


def get_blog_post(slug: str, *, include_drafts: bool = False) -> Optional[BlogPost]:
    for post in list_blog_posts(include_drafts=include_drafts):
        if post.slug == slug:
            return post
    return None


@contextmanager
def _lock_posts_directory():
    # Lock the stable directory across web workers without adding a file to Git.
    directory = os.open(_POSTS_DIR, os.O_RDONLY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        yield
    finally:
        os.close(directory)


def _get_post_for_edit(slug: str, expected_version: str) -> BlogPost:
    post = get_blog_post(slug, include_drafts=True)
    if post is None or post.edit_version != expected_version:
        raise BlogPostEditConflict("This post changed. Reload it before saving.")
    return post


def _write_post(content: str, destination: Path) -> None:
    source_stat = destination.stat()
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=destination.parent,
            suffix=".tmp", delete=False,
        ) as temporary:
            temporary_path = Path(temporary.name)
            temporary.write(content)
        temporary_path.chmod(source_stat.st_mode & 0o777)
        # A root-owned Docker process must not take ownership of Git files.
        temporary_stat = temporary_path.stat()
        temporary_owner = (temporary_stat.st_uid, temporary_stat.st_gid)
        source_owner = (source_stat.st_uid, source_stat.st_gid)
        if os.geteuid() == 0 and temporary_owner != source_owner:
            os.chown(temporary_path, source_stat.st_uid, source_stat.st_gid)
        os.replace(temporary_path, destination)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def save_blog_post(slug: str, content: str, expected_version: str) -> BlogPost:
    """Validate and atomically update an existing Markdown post."""

    content = content.replace("\r\n", "\n").replace("\r", "\n")
    with _lock_posts_directory():
        post = _get_post_for_edit(slug, expected_version)
        destination = post.source_path
        edited = _parse_post_text(content, destination)
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", edited.slug):
            raise ValueError("The slug must contain lowercase letters, digits and hyphens.")
        if any(
            other.slug == edited.slug and other.source_path != post.source_path
            for other in list_blog_posts(include_drafts=True)
        ):
            raise ValueError("Another blog post already uses this slug.")

        _write_post(content, destination)
        return edited


def set_blog_post_draft(slug: str, is_draft: bool, expected_version: str) -> BlogPost:
    """Publish or unpublish a saved post by moving its source file."""

    with _lock_posts_directory():
        post = _get_post_for_edit(slug, expected_version)
        if post.is_draft == is_draft:
            return post

        directory = _POSTS_DIR / "drafts" if is_draft else _POSTS_DIR
        destination = directory / post.source_path.name
        if destination.exists():
            raise ValueError("A file with this name already exists in the destination.")
        directory.mkdir(parents=True, exist_ok=True)
        post.source_path.rename(destination)
        return _parse_post(destination)


def list_blog_tags() -> List[str]:
    tags = {tag for post in list_blog_posts() for tag in post.tags}
    return sorted(tags, key=lambda value: value.lower())


def blog_sitemap_entries(base_url: str) -> List[dict]:
    posts = list_blog_posts()
    entries = [
        {
            "loc": f"{base_url}/blog",
            "changefreq": "weekly",
            "priority": "0.6",
            "lastmod": posts[0].published_on.isoformat() if posts else datetime.utcnow().date().isoformat(),
        }
    ]
    for post in posts:
        entries.append(
            {
                "loc": f"{base_url}/blog/{post.slug}",
                "changefreq": "monthly",
                "priority": "0.5",
                "lastmod": post.published_on.isoformat(),
            }
        )
    return entries
