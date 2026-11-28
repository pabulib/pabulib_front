import unittest
from email.message import EmailMessage
from html.parser import HTMLParser
from unittest.mock import patch

from flask import Flask

from app.services.blog_service import _render_markdown
from app.services.newsletter_service import (
    _style_email_markdown_html,
    render_newsletter_html,
    send_newsletter_email,
)


class _TableParser(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.tables = []
        self._stack = []
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        if tag == "table":
            table = {"attrs": dict(attrs), "cells": []}
            self._stack.append(table)
            if table["attrs"].get("role") != "presentation":
                self.tables.append(table)
        elif tag in {"th", "td"} and self._stack:
            self._stack[-1]["cells"].append((tag, attrs))

    def handle_endtag(self, tag):
        if tag == "table":
            self._stack.pop()


def _css(style):
    return dict(
        (name.strip(), value.strip())
        for declaration in style.split(";")
        if ":" in declaration
        for name, value in [declaration.split(":", 1)]
    )


class NewsletterRenderingTests(unittest.TestCase):
    markdown = """| City | Edition | Files | Projects | Vote records |
| --- | :--- | :---: | ---: | ---: |
| [Łódź](/?city=lodz&year=2026) | 2026 | 37 | 725 | 97,039 |
| **Total** | | **37** | **725** | **97,039** |
"""

    def assert_table_styles(self, html):
        tables = _TableParser(html).tables
        self.assertEqual(len(tables), 1)
        table = tables[0]
        self.assertEqual(_css(table["attrs"]["style"])["border-collapse"], "collapse")
        self.assertEqual(len(table["cells"]), 15)
        for index, (tag, attributes) in enumerate(table["cells"]):
            self.assertEqual(sum(name == "style" for name, _ in attributes), 1)
            styles = _css(dict(attributes)["style"])
            border = "#cbd5e1" if tag == "th" else "#e2e8f0"
            self.assertEqual(styles["border"], f"1px solid {border}")
            self.assertEqual(styles["padding"], "10px")
            self.assertEqual(
                styles["text-align"],
                ["left", "left", "center", "right", "right"][index % 5],
            )
            if tag == "th":
                self.assertEqual(styles["background"], "#f1f5f9")

    def test_table_styles_in_body_header_and_footer(self):
        for location in ("body_html", "header_html", "footer_html"):
            with self.subTest(location=location):
                parts = {"body_html": "<p>News</p>", location: _render_markdown(self.markdown)}
                self.assert_table_styles(render_newsletter_html(**parts))

    def test_sent_html_preserves_table_styles_and_content(self):
        app = Flask(__name__)
        app.add_url_rule(
            "/newsletter/unsubscribe/<token>",
            endpoint="main.newsletter_unsubscribe",
            view_func=lambda token: "",
        )
        with app.test_request_context(base_url="https://pabulib.org"), patch(
            "app.services.newsletter_service._base_message", return_value=EmailMessage()
        ), patch("app.services.newsletter_service._send_message") as send:
            send_newsletter_email(
                recipient_email="test@example.org",
                subject="Table rendering test",
                body_html=_render_markdown(self.markdown),
                body_text=self.markdown,
                unsubscribe_token="test-token",
                recipient_name="Test",
            )
        send.assert_called_once()
        html = send.call_args.args[0].get_body(preferencelist=("html",)).get_content()
        self.assert_table_styles(html)
        self.assertIn('href="https://pabulib.org/?city=lodz&amp;year=2026"', html)
        self.assertIn("Łódź", html)
        self.assertIn("<strong>97,039</strong>", html)

    def test_table_attributes_and_existing_styles_are_preserved(self):
        for style in ('"text-align:right;"', "'text-align:right;'", "text-align:right;"):
            with self.subTest(style=style):
                html = _style_email_markdown_html(
                    '<table class="stats" style="width:90%;"><tr>'
                    f'<th scope="col" style={style}>Files</th></tr><tr>'
                    f'<td colspan="2" data-label="Files > 0" style={style}>37</td>'
                    '</tr></table>'
                )
                table = _TableParser(html).tables[0]
                self.assertEqual(table["attrs"]["class"], "stats")
                self.assertEqual(_css(table["attrs"]["style"])["width"], "90%")
                header, cell = [dict(attrs) for _, attrs in table["cells"]]
                self.assertEqual(header["scope"], "col")
                self.assertEqual(cell["colspan"], "2")
                self.assertEqual(cell["data-label"], "Files > 0")
                for attributes in (header, cell):
                    self.assertEqual(_css(attributes["style"])["padding"], "10px")
                    self.assertEqual(_css(attributes["style"])["text-align"], "right")


if __name__ == "__main__":
    unittest.main()
