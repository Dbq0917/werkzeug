"""WSGI middleware serving assets through a shared release index.

.. autoclass:: ReleaseMiddleware
    :members:

.. versionadded:: 3.2
"""

from __future__ import annotations

import html
import json
import typing as t
import wsgiref.types as wt

from ..release import ReleaseError
from ..release import ReleaseManager
from ..utils import send_file
from ..wrappers import Request
from ..wrappers import Response


def _render_status_html(status: dict[str, t.Any]) -> str:
    def esc(value: t.Any) -> str:
        return html.escape("" if value is None else str(value))

    rows = "".join(
        "<tr>"
        f"<td>{esc(event.get('seq'))}</td>"
        f"<td>{esc(event.get('at'))}</td>"
        f"<td>{esc(event.get('kind'))}</td>"
        f"<td>{esc(event.get('version'))}</td>"
        f"<td>{esc(event.get('rows') or event.get('file_count') or '')}</td>"
        "</tr>"
        for event in status.get("history", [])
    )
    servers = "".join(
        "<tr>"
        f"<td>{esc(server.get('server_id'))}</td>"
        f"<td>{esc(server.get('version'))}</td>"
        f"<td>{esc(server.get('layout'))}</td>"
        f"<td>{esc(server.get('row_count'))}</td>"
        f"<td>{esc(server.get('at'))}</td>"
        "</tr>"
        for server in status.get("servers", [])
    )
    invalid = "".join(
        "<li>"
        f"<code>{esc(row.get('raw'))}</code> &mdash; {esc(row.get('reason'))} "
        f"(line {esc(row.get('line_number'))})"
        "</li>"
        for row in status.get("invalid_rows", [])
    )
    quarantine_dir = esc(status.get("quarantine_dir"))
    history_body = rows or "<tr><td colspan='5'>no events</td></tr>"
    servers_body = servers or "<tr><td colspan='5'>no observations</td></tr>"
    return (
        "<!doctype html>\n"
        '<html lang="zh-CN">\n<head>\n<meta charset="utf-8">\n'
        "<title>Release index status</title>\n<style>\n"
        "body { font-family: system-ui, sans-serif; margin: 2rem; "
        "color: #1a1a1a; }\n"
        "h1 { font-size: 1.4rem; }\n"
        "table { border-collapse: collapse; margin: 1rem 0; }\n"
        "th, td { border: 1px solid #ccc; padding: 0.35rem 0.7rem; "
        "text-align: left; font-size: 0.9rem; }\n"
        "th { background: #f4f4f5; }\n"
        ".meta { color: #555; font-size: 0.9rem; }\n"
        "code { background: #f4f4f5; padding: 0.1rem 0.3rem; }\n"
        "</style>\n</head>\n<body>\n"
        "<h1>Static release index</h1>\n"
        '<p class="meta">server <code>' + esc(status.get("server_id")) + "</code> "
        "&middot; version <strong>" + esc(status.get("version")) + "</strong> "
        "&middot; layout <strong>" + esc(status.get("layout")) + "</strong> "
        f"&middot; rows {esc(status.get('row_count'))} &middot; "
        "<code>" + esc(status.get("index_path")) + "</code></p>\n"
        "<h2>Rotation history</h2>\n<table>\n"
        "<thead><tr><th>#</th><th>time (UTC)</th><th>event</th>"
        "<th>version</th><th>rows</th></tr></thead>\n"
        "<tbody>" + history_body + "</tbody>\n"
        "</table>\n"
        "<h2>Servers sharing this index</h2>\n<table>\n"
        "<thead><tr><th>server</th><th>version</th><th>layout</th>"
        "<th>rows</th><th>last seen</th></tr></thead>\n"
        "<tbody>" + servers_body + "</tbody>\n"
        "</table>\n"
        "<h2>Quarantined rows</h2>\n"
        f"<ul>{invalid or '<li>none</li>'}</ul>\n"
        '<p class="meta">Raw rows are preserved under <code>'
        f"{quarantine_dir}</code>.<br>"
        "JSON status: append <code>?format=json</code> or send "
        "<code>Accept: application/json</code>.</p>\n"
        "</body>\n</html>\n"
    )


class ReleaseMiddleware:
    """Serve the assets mapped by a shared :class:`~werkzeug.release.ReleaseManager`.

    Requests under ``prefix`` are resolved through the release index and
    sent with conditional/range support.  Paths that are not mapped are
    forwarded to ``app``.  ``status_path`` exposes the auditable release
    state as JSON (or HTML with ``?format=html``).

    :param app: WSGI application for paths this middleware does not handle.
        Pass :class:`werkzeug.exceptions.NotFound` for a pure static server.
    :param manager: The release manager bound to the shared release root.
    :param prefix: URL prefix served by the release index, e.g. ``"/static"``.
    :param status_path: Path of the status/audit endpoint; set to ``None``
        to disable it.
    """

    def __init__(
        self,
        app: wt.WSGIApplication,
        manager: ReleaseManager,
        *,
        prefix: str = "/static",
        status_path: str | None = "/_release/status",
    ) -> None:
        self.app = app
        self.manager = manager
        self.prefix = prefix.rstrip("/") or "/"
        self.status_path = status_path

    def _relative_path(self, path: str) -> str | None:
        if self.prefix == "/":
            return path.lstrip("/")
        if path == self.prefix or path.startswith(self.prefix + "/"):
            return path[len(self.prefix) :].lstrip("/")
        return None

    def _status_response(self, request: Request) -> Response:
        status = self.manager.status()
        wants_html = request.args.get("format") == "html" or (
            "text/html" in request.headers.get("Accept", "")
            and "application/json" not in request.headers.get("Accept", "")
        )
        if wants_html:
            return Response(
                _render_status_html(status),
                mimetype="text/html; charset=utf-8",
            )
        return Response(
            json.dumps(status, ensure_ascii=False, indent=2),
            mimetype="application/json; charset=utf-8",
        )

    def __call__(
        self,
        environ: wt.WSGIEnvironment,
        start_response: wt.StartResponse,
    ) -> t.Iterable[bytes]:
        request = Request(environ)

        if self.status_path is not None and request.path == self.status_path:
            return self._status_response(request)(environ, start_response)

        relative = self._relative_path(request.path)
        if relative is not None:
            try:
                asset = self.manager.resolve(relative)
            except ReleaseError:
                asset = None
            if asset is not None:
                response = send_file(
                    str(asset.path),
                    environ,
                    mimetype=asset.content_type,
                    max_age=asset.cache_timeout,
                    conditional=True,
                )
                response.headers["X-Release-Version"] = asset.version
                response.headers["X-Release-Layout"] = asset.layout
                return response(environ, start_response)

        return self.app(environ, start_response)


def create_release_app(
    root: str,
    *,
    prefix: str = "/static",
    status_path: str | None = "/_release/status",
    app: wt.WSGIApplication | None = None,
    **manager_kwargs: t.Any,
) -> ReleaseMiddleware:
    """Build a ready-to-use WSGI release application for ``root``.

    When ``app`` is not given, unmapped paths return ``404 Not Found``.
    """
    from ..exceptions import NotFound

    manager = ReleaseManager(root, prefix=prefix, **manager_kwargs)
    fallback = app if app is not None else NotFound()
    return ReleaseMiddleware(
        fallback,
        manager,
        prefix=prefix,
        status_path=status_path,
    )
