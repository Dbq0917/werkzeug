"""Demo of the atomic shared static-release index.

The script builds a release root with two complete versions, then serves
the active index through :class:`werkzeug.middleware.release.ReleaseMiddleware`.
Every server process started against the same ``--root`` shares one index.

Run it::

    .venv/bin/python examples/release_static.py --port 5000

In another terminal, inspect the served asset and the audit view::

    curl -i http://127.0.0.1:5000/static/css/style.css
    curl http://127.0.0.1:5000/_release/status

Publish a new version without restarting the server; the next request uses
the whole new set on every server sharing the root::

    .venv/bin/python - <<'PY'
    from werkzeug.release import ReleaseManager

    manager = ReleaseManager("<root printed by the demo>", server_id="publisher")
    manager.publish(
        "2026.12.07-v3",
        {"css/style.css": b"body { color: green; }\n"},
    )
    PY
"""

from __future__ import annotations

import argparse
import pathlib
import tempfile

from werkzeug.exceptions import NotFound
from werkzeug.middleware.release import ReleaseMiddleware
from werkzeug.release import ReleaseManager
from werkzeug.serving import run_simple

CSS_V1 = b"body { color: #b00020; }\n"
CSS_V2 = b"body { color: #0066cc; }\n"
LOGO_V1 = (
    b'<svg xmlns="http://www.w3.org/2000/svg" width="32" height="32">'
    b'<rect width="32" height="32" fill="#b00020"/></svg>\n'
)
LOGO_V2 = (
    b'<svg xmlns="http://www.w3.org/2000/svg" width="32" height="32">'
    b'<rect width="32" height="32" fill="#0066cc"/></svg>\n'
)


def build_app(root: pathlib.Path) -> ReleaseMiddleware:
    manager = ReleaseManager(root, server_id="demo-server")
    manager.publish(
        "2026.12.07-v1",
        {"css/style.css": CSS_V1, "img/logo.svg": LOGO_V1},
        actor="demo",
        note="initial release",
    )
    manager.publish(
        "2026.12.07-v2",
        {"css/style.css": CSS_V2, "img/logo.svg": LOGO_V2},
        actor="demo",
        note="new palette, switched as one complete set",
    )
    return ReleaseMiddleware(NotFound(), manager, prefix="/static")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=pathlib.Path,
        default=pathlib.Path(tempfile.mkdtemp(prefix="werkzeug-release-demo-")),
        help="shared release root (defaults to a new temporary directory)",
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5000)
    args = parser.parse_args()

    app = build_app(args.root)
    print(f"release root: {args.root}")
    print(f"asset URL:    http://{args.host}:{args.port}/static/css/style.css")
    print(f"status page:  http://{args.host}:{args.port}/_release/status")
    run_simple(args.host, args.port, app, use_reloader=False)


if __name__ == "__main__":
    main()
