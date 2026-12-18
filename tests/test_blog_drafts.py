import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from flask import Flask

from app import routes, routes_admin
from app.pabustats import bp as pabustats_bp
from app.services import blog_service


def post_text(slug, title, body):
    return (
        f"---\nslug: {slug}\ntitle: {title}\ndate: 2026-12-18\n"
        f"tags: {slug}\n---\n\n{body}\n"
    )


class BlogDraftTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.posts = Path(self.directory.name)
        (self.posts / "drafts").mkdir()
        self.public = self.posts / "public.md"
        self.draft = self.posts / "drafts" / "draft.md"
        self.source = post_text("private-draft", "Private draft", "Draft text.")
        self.public.write_text(post_text("public-post", "Public post", "Public text."))
        self.draft.write_text(self.source)
        for patcher in (
            patch.object(blog_service, "_POSTS_DIR", self.posts),
            patch.dict(os.environ, {"PUBLIC_BASE_URL": ""}),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

        template_dir = Path(blog_service.__file__).resolve().parents[1] / "templates"
        self.app = Flask("app", template_folder=str(template_dir))
        self.app.config.update(TESTING=True, SECRET_KEY="test", RATELIMIT_ENABLED=False)
        self.app.register_blueprint(routes.bp)
        self.app.register_blueprint(routes_admin.bp)
        self.app.register_blueprint(pabustats_bp)

        @self.app.context_processor
        def template_context():
            return {"now": datetime.now(), "google_analytics_id": ""}

        self.client = self.app.test_client()

    def login(self):
        with self.client.session_transaction() as session:
            session["admin_user_id"] = 1
            session["admin_csrf_token"] = "test-token"

    def version(self):
        return blog_service.get_blog_post("private-draft", include_drafts=True).edit_version

    def test_public_views_exclude_draft_even_for_admin(self):
        for logged_in in (False, True):
            if logged_in:
                self.login()
            index = self.client.get("/blog")
            self.assertIn(b"Public post", index.data)
            self.assertNotIn(b"Private draft", index.data)
            self.assertEqual(self.client.get("/blog/private-draft").status_code, 404)
            self.assertEqual(self.client.get("/blog/private-draft/og-image.png").status_code, 404)
            self.assertNotIn(b"private-draft", self.client.get("/feed.xml").data)
            self.assertNotIn("private-draft", blog_service.list_blog_tags())
            self.assertFalse(any("private-draft" in item["loc"] for item in blog_service.blog_sitemap_entries("https://example.com")))

    def test_admin_can_preview_edit_publish_and_unpublish(self):
        preview = "/admin/blog/private-draft/preview"
        editor = "/admin/blog/private-draft/edit"
        status = "/admin/blog/private-draft/status"
        for path in ("/admin/blog", preview, editor):
            self.assertEqual(self.client.get(path).status_code, 302)
        self.login()
        self.assertIn(b"Private draft", self.client.get("/admin/blog").data)
        response = self.client.get(preview)
        self.assertIn(b"Draft text.", response.data)
        self.assertEqual(response.headers["X-Robots-Tag"], "noindex, nofollow")
        self.assertIn("no-store", response.headers["Cache-Control"])
        response = self.client.get(editor)
        self.assertEqual(response.status_code, 200)
        self.assertIn(b"app/blog_posts/drafts/draft.md", response.data)

        edit = self.source.replace("Draft text.", "Edited draft.")
        version = self.version()
        self.assertEqual(self.client.post(editor, data={"content": edit, "version": version}).status_code, 400)
        self.assertEqual(
            self.client.post(editor, data={"content": edit, "version": version, "csrf_token": "test-token"}).status_code,
            302,
        )
        self.assertEqual(self.draft.read_text(), edit)
        self.assertIn(b"Edited draft.", self.client.get(preview).data)
        self.assertEqual(self.client.get("/blog/private-draft").status_code, 404)

        self.assertEqual(
            self.client.post(status, data={"action": "publish", "version": self.version(), "csrf_token": "test-token"}).status_code,
            302,
        )
        self.assertFalse(self.draft.exists())
        self.assertEqual((self.posts / "draft.md").read_text(), edit)
        self.assertIn(b"app/blog_posts/draft.md", self.client.get(editor).data)
        self.assertIn(b"Edited draft.", self.client.get("/blog/private-draft").data)
        self.assertIn(b"private-draft", self.client.get("/feed.xml").data)
        self.assertEqual(
            self.client.post(status, data={"action": "unpublish", "version": self.version(), "csrf_token": "test-token"}).status_code,
            302,
        )
        self.assertTrue(self.draft.exists())
        self.assertEqual(self.draft.read_text(), edit)
        self.assertFalse((self.posts / "draft.md").exists())
        self.assertEqual(self.client.get("/blog/private-draft").status_code, 404)

    def test_invalid_or_stale_edit_preserves_source(self):
        self.login()
        editor = "/admin/blog/private-draft/edit"
        form = {"csrf_token": "test-token", "version": self.version()}
        invalid = self.client.post(editor, data={**form, "content": "Missing front matter"})
        self.assertEqual(invalid.status_code, 400)
        duplicate = self.client.post(editor, data={**form, "content": self.source.replace("slug: private-draft", "slug: public-post")})
        self.assertEqual(duplicate.status_code, 400)
        self.assertEqual(self.draft.read_text(), self.source)

        blog_service.save_blog_post("private-draft", self.source.replace("Draft text.", "New text."), form["version"])
        stale = self.client.post(editor, data={**form, "content": self.source})
        self.assertEqual(stale.status_code, 409)
        self.assertIn("New text.", self.draft.read_text())

    def test_published_post_edits_and_moves_use_the_source_files(self):
        legacy_edits = self.posts / "persistent"
        with patch.dict(os.environ, {"BLOG_POST_EDITS_DIR": str(legacy_edits)}):
            public = blog_service.get_blog_post("public-post")
            edited_content = self.public.read_text().replace("Public text.", "Updated text.")
            edited = blog_service.save_blog_post("public-post", edited_content, public.edit_version)
            self.assertEqual(edited.source_path, self.public)
            self.assertEqual(self.public.read_text(), edited_content)

            draft = blog_service.set_blog_post_draft("public-post", True, edited.edit_version)
            draft_path = self.posts / "drafts" / "public.md"
            self.assertFalse(self.public.exists())
            self.assertEqual(draft.source_path, draft_path)
            self.assertEqual(draft_path.read_text(), edited_content)
            self.assertIsNone(blog_service.get_blog_post("public-post"))

            published = blog_service.set_blog_post_draft("public-post", False, draft.edit_version)
            self.assertEqual(published.source_path, self.public)
            self.assertEqual(self.public.read_text(), edited_content)
            self.assertFalse(draft_path.exists())
            self.assertFalse(legacy_edits.exists())


if __name__ == "__main__":
    unittest.main()
