"""Release group: atomic static-asset publishing with a shared index.

These tests exercise the whole story from the release incident report:
atomic whole-set switches, two servers sharing one index, crash recovery
to the previous set or the legacy flat layout, defaulted rows, quarantine
and self-healing of bad rows, and the rotation audit view plus the WSGI
serving layer.
"""

from __future__ import annotations

import json
import shutil
import threading

import pytest

from werkzeug.exceptions import NotFound
from werkzeug.middleware.release import create_release_app
from werkzeug.middleware.release import ReleaseMiddleware
from werkzeug.release import AssetRow
from werkzeug.release import atomic_write_text
from werkzeug.release import parse_index_text
from werkzeug.release import ReleaseError
from werkzeug.release import ReleaseManager
from werkzeug.release import ReleaseUnavailable
from werkzeug.release import render_index
from werkzeug.test import Client

pytestmark = pytest.mark.release


class BufferedClient(Client):
    """Client that consumes and closes file responses like a WSGI server."""

    def get(self, *args, **kwargs):
        kwargs.setdefault("buffered", True)
        return super().get(*args, **kwargs)


CSS_V1 = "body { color: red; }\n"
CSS_V2 = "body { color: blue; }\n"
PNG_V1 = b"\x89PNG\r\n\x1a\n-v1"
PNG_V2 = b"\x89PNG\r\n\x1a\n-v2-longer"


def make_manager(tmp_path, *, name="site", server_id="srv-1", **kwargs):
    return ReleaseManager(tmp_path / name, server_id=server_id, **kwargs)


def make_client(manager, *, prefix="/static", status_path="/_release/status"):
    app = ReleaseMiddleware(NotFound(), manager, prefix=prefix, status_path=status_path)
    return BufferedClient(app), app


def read_asset(manager, path):
    asset = manager.resolve(path)
    assert asset is not None
    return asset.path.read_bytes(), asset


# ---------------------------------------------------------------------------
# Index parsing and row defaults
# ---------------------------------------------------------------------------


def test_parse_csv_rows_apply_defaults():
    text = (
        "path,file,content_type,cache_timeout,checksum\n"
        "css/style.css,,,,\n"
        "img/logo.png,assets/logo.png,image/png,3600,\n"
    )
    parsed = parse_index_text(text, source="unit")
    assert parsed.format == "csv"
    assert parsed.invalid == []
    assert [row.path for row in parsed.rows] == ["css/style.css", "img/logo.png"]

    first = parsed.rows[0]
    # Missing optional mapping fields default: file == path, no overrides.
    assert first.file == "css/style.css"
    assert first.content_type is None
    assert first.cache_timeout is None
    assert first.checksum is None

    second = parsed.rows[1]
    assert second.file == "assets/logo.png"
    assert second.content_type == "image/png"
    assert second.cache_timeout == 3600


def test_parse_jsonl_keeps_bad_rows_without_rejecting_mapping():
    text = (
        '{"path": "ok.css"}\n'
        "{this is not json\n"
        '{"path": "../escape.css"}\n'
        '["not", "an", "object"]\n'
    )
    parsed = parse_index_text(text, source="unit.jsonl")
    assert parsed.format == "jsonl"
    assert [row.path for row in parsed.rows] == ["ok.css"]
    assert len(parsed.invalid) == 3
    assert parsed.invalid[0].line_number == 2
    assert "invalid JSON" in parsed.invalid[0].reason
    assert "escapes" in parsed.invalid[1].reason
    assert "JSON row must be an object" in parsed.invalid[2].reason
    # The unrecognized raw lines are retained verbatim for quarantine.
    assert "this is not json" in parsed.invalid[0].raw
    assert '["not", "an", "object"]' in parsed.invalid[2].raw


def test_parse_csv_rejects_malformed_optional_fields_as_rows():
    text = (
        "path,file,content_type,cache_timeout,checksum\n"
        "good.css,good.css,,,\n"
        "bad-time.css,bad-time.css,,soon,\n"
        "bad-sum.css,bad-sum.css,,,sha256=zzz\n"
        "escape.css,../escape.css,,,\n"
    )
    parsed = parse_index_text(text, source="unit.csv")
    assert [row.path for row in parsed.rows] == ["good.css"]
    reasons = " | ".join(item.reason for item in parsed.invalid)
    assert "cache_timeout" in reasons
    assert "checksum" in reasons
    assert "escapes" in reasons


# ---------------------------------------------------------------------------
# Publishing and atomic whole-set switches
# ---------------------------------------------------------------------------


def test_publish_creates_versioned_tree_and_shared_index(tmp_path):
    manager = make_manager(tmp_path)
    release = manager.publish(
        "v1",
        {"css/style.css": CSS_V1.encode(), "img/logo.png": PNG_V1},
        actor="ci",
        note="first release",
    )

    root = tmp_path / "site"
    assert release.version == "v1"
    assert release.row_count == 2
    assert (root / "releases" / "v1" / "css" / "style.css").read_text() == CSS_V1
    assert (root / "releases" / "v1" / "img" / "logo.png").read_bytes() == PNG_V1

    index_text = (root / "index.csv").read_text(encoding="utf-8")
    assert "# layout=versioned" in index_text
    assert "# version=v1" in index_text
    assert "# content_root=releases/v1" in index_text
    assert "css/style.css" in index_text and "img/logo.png" in index_text

    history = manager.status()["history"]
    assert [event["kind"] for event in history] == ["published"]
    assert history[0]["version"] == "v1"
    assert history[0]["actor"] == "ci"

    data, asset = read_asset(manager, "css/style.css")
    assert data == CSS_V1.encode()
    assert asset.content_type == "text/css"
    assert asset.version == "v1"
    assert asset.layout == "versioned"


def test_switch_activates_whole_set_and_keeps_previous_index(tmp_path):
    manager = make_manager(tmp_path)
    manager.publish("v1", {"css/style.css": CSS_V1.encode(), "img/logo.png": PNG_V1})
    manager.publish("v2", {"css/style.css": CSS_V2.encode(), "img/logo.png": PNG_V2})

    # Every mapped entry of the new set resolves to v2 at once.
    css_data, css_asset = read_asset(manager, "css/style.css")
    png_data, png_asset = read_asset(manager, "img/logo.png")
    assert css_data == CSS_V2.encode()
    assert png_data == PNG_V2
    assert css_asset.version == "v2" and png_asset.version == "v2"

    root = tmp_path / "site"
    assert "# version=v2" in (root / "index.csv").read_text(encoding="utf-8")
    previous = (root / "index.csv.prev").read_text(encoding="utf-8")
    assert "# version=v1" in previous
    # Atomic replace leaves no temp index or staging debris behind.
    assert list(root.glob(".index.csv.tmp-*")) == []
    assert list((root / "releases").glob(".*.tmp-*")) == []
    assert (root / "staging").is_dir() and list((root / "staging").iterdir()) == []

    versions = [event["version"] for event in manager.status()["history"]]
    assert versions == ["v1", "v2"]


def test_publish_from_source_directory_preserves_subdirectories(tmp_path):
    source = tmp_path / "build"
    (source / "css").mkdir(parents=True)
    (source / "img").mkdir()
    (source / "css" / "style.css").write_text(CSS_V1, encoding="utf-8")
    (source / "img" / "logo.png").write_bytes(PNG_V1)

    manager = make_manager(tmp_path)
    manager.publish("build-1", source_dir=source)

    data, _ = read_asset(manager, "css/style.css")
    assert data == CSS_V1.encode()
    data, _ = read_asset(manager, "img/logo.png")
    assert data == PNG_V1


def test_publish_rejects_unsafe_version_and_empty_set(tmp_path):
    manager = make_manager(tmp_path)
    with pytest.raises(ReleaseError):
        manager.publish("../escape", {"a.css": b"x"})
    with pytest.raises(ReleaseError):
        manager.publish("v-empty", {})


def test_concurrent_resolves_during_switch_never_break(tmp_path):
    manager = make_manager(tmp_path)
    manager.publish("v1", {"style.css": b"v1-body"})
    errors: list[Exception] = []
    allowed = {b"v1-body", b"v2-body", b"v3-body"}

    def worker() -> None:
        try:
            for _ in range(50):
                asset = manager.resolve("style.css")
                assert asset is not None
                assert asset.path.read_bytes() in allowed
        except Exception as exc:  # pragma: no cover - reported via assertion
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    manager.publish("v2", {"style.css": b"v2-body"})
    manager.publish("v3", {"style.css": b"v3-body"})
    for thread in threads:
        thread.join()
    assert errors == []


# ---------------------------------------------------------------------------
# Two servers sharing one index
# ---------------------------------------------------------------------------


def test_two_servers_share_index_and_converge_on_next_access(tmp_path):
    root = tmp_path / "shared"
    server_a = ReleaseManager(root, server_id="node-a")
    server_b = ReleaseManager(root, server_id="node-b")

    server_a.publish("v1", {"css/style.css": CSS_V1.encode(), "img/logo.png": PNG_V1})
    assert server_a.resolve("css/style.css").path.read_bytes() == CSS_V1.encode()
    assert server_b.resolve("css/style.css").path.read_bytes() == CSS_V1.encode()

    # The deployer switches the single shared index; the other server has
    # no private current-version state and picks it up on its next read.
    server_a.publish("v2", {"css/style.css": CSS_V2.encode(), "img/logo.png": PNG_V2})
    asset_b = server_b.resolve("css/style.css")
    assert asset_b is not None and asset_b.version == "v2"
    assert asset_b.path.read_bytes() == CSS_V2.encode()
    assert server_b.resolve("img/logo.png").path.read_bytes() == PNG_V2

    states = {state["server_id"]: state for state in server_a.status()["servers"]}
    assert set(states) == {"node-a", "node-b"}
    assert states["node-a"]["version"] == "v2"
    assert states["node-b"]["version"] == "v2"


# ---------------------------------------------------------------------------
# Crash recovery: previous set or flat fallback
# ---------------------------------------------------------------------------


def _seed_good_v1(root) -> ReleaseManager:
    manager = ReleaseManager(root, server_id="deployer")
    manager.publish("v1", {"css/style.css": CSS_V1.encode(), "img/logo.png": PNG_V1})
    shutil.copy2(root / "index.csv", root / "index.csv.prev")
    return manager


def _simulate_half_landed_v2(root):
    partial_css = root / "releases" / "v2" / "css"
    partial_css.mkdir(parents=True, exist_ok=True)
    (partial_css / "style.css").write_text(CSS_V2, encoding="utf-8")
    damaged_index = render_index(
        version="v2",
        layout="versioned",
        rows=[AssetRow("css/style.css"), AssetRow("img/logo.png")],
        content_root="releases/v2",
    )
    atomic_write_text(root / "index.csv", damaged_index)


def test_restart_after_killed_switch_rolls_back_to_previous_set(tmp_path):
    root = tmp_path / "site"
    _seed_good_v1(root)
    _simulate_half_landed_v2(root)

    # A new process starts against the shared root after the force kill.
    restarted = ReleaseManager(root, server_id="after-kill")

    status = restarted.status()
    assert status["version"] == "v1"
    assert status["recovery"]["action"] == "previous"
    assert "recovered_previous" in [event["kind"] for event in status["history"]]

    css_data, css_asset = read_asset(restarted, "css/style.css")
    png_data, _ = read_asset(restarted, "img/logo.png")
    assert css_data == CSS_V1.encode()
    assert png_data == PNG_V1
    assert css_asset.version == "v1"

    # The half-written index was preserved for forensics, not lost.
    assert list((root / "quarantine").glob("broken-index-*.txt"))


def test_restart_falls_back_to_legacy_flat_layout(tmp_path):
    root = tmp_path / "site"
    _seed_good_v1(root)
    _simulate_half_landed_v2(root)
    (root / "index.csv.prev").unlink()

    flat = root / "flat"
    flat.mkdir()
    (flat / "style.css").write_text("/* flat old layout */\n", encoding="utf-8")
    (flat / "logo.png").write_bytes(b"flat-png-bytes")

    restarted = ReleaseManager(root, server_id="after-kill")
    status = restarted.status()
    assert status["layout"] == "flat"
    assert status["version"] == "legacy-flat"
    assert status["recovery"]["action"] == "flat"
    assert "recovered_flat" in [event["kind"] for event in status["history"]]

    css_data, css_asset = read_asset(restarted, "style.css")
    png_data, _ = read_asset(restarted, "logo.png")
    assert css_data == b"/* flat old layout */\n"
    assert png_data == b"flat-png-bytes"
    assert css_asset.content_type == "text/css"


def test_legacy_flat_directory_is_adopted_on_first_start(tmp_path):
    root = tmp_path / "app"
    old_static = root / "legacy"
    old_static.mkdir(parents=True)
    (old_static / "style.css").write_text(CSS_V1, encoding="utf-8")
    (old_static / "logo.png").write_bytes(PNG_V1)
    (old_static / "readme.txt").write_text("old flat deploy\n", encoding="utf-8")

    manager = ReleaseManager(root, flat_dir=old_static, server_id="legacy-server")
    status = manager.status()
    assert status["layout"] == "flat"
    assert status["row_count"] == 3
    assert status["history"][0]["kind"] == "adopt_flat"

    css_data, css_asset = read_asset(manager, "style.css")
    assert css_data == CSS_V1.encode()
    # Missing optional items get defaults: MIME guessed, no explicit cache.
    assert css_asset.content_type == "text/css"
    assert css_asset.cache_timeout is None
    assert css_asset.version == "legacy-flat"
    assert css_asset.row.file == "style.css"
    assert read_asset(manager, "logo.png")[1].content_type == "image/png"
    assert read_asset(manager, "readme.txt")[1].content_type == "text/plain"


def test_unrecoverable_root_raises_release_unavailable(tmp_path):
    root = tmp_path / "doomed"
    root.mkdir()
    atomic_write_text(
        root / "index.csv",
        render_index(
            version="ghost",
            layout="versioned",
            rows=[AssetRow("missing.css")],
            content_root="releases/ghost",
        ),
    )
    with pytest.raises(ReleaseUnavailable):
        ReleaseManager(root, server_id="doomed")


# ---------------------------------------------------------------------------
# Bad rows: preserved and self-healing across restarts
# ---------------------------------------------------------------------------


BAD_CSV_INDEX = """\
# werkzeug-release-index/1
# layout=versioned
# version=badfixture
# content_root=releases/badfixture
path,file,content_type,cache_timeout,checksum
ok.css,ok.css,,,
bad-time.css,bad-time.css,,not-an-int,
../escape.css,../escape.css,,,
bad-sum.css,bad-sum.css,,,sha256=zzz
"""


def test_bad_rows_quarantined_and_index_self_heals_across_restart(tmp_path):
    root = tmp_path / "heal"
    content = root / "releases" / "badfixture"
    content.mkdir(parents=True)
    (content / "ok.css").write_text("ok", encoding="utf-8")
    (root / "index.csv").write_text(BAD_CSV_INDEX, encoding="utf-8")

    first = ReleaseManager(root, server_id="healer-1")
    status = first.status()
    assert len(status["invalid_rows"]) == 3
    assert read_asset(first, "ok.css")[0] == b"ok"

    quarantine_files = list((root / "quarantine").glob("invalid-rows-*.log"))
    assert len(quarantine_files) == 1
    quarantined = quarantine_files[0].read_text(encoding="utf-8")
    # The unrecognized rows are kept verbatim, never dropped.
    assert "not-an-int" in quarantined
    assert "../escape.css" in quarantined
    assert "sha256=zzz" in quarantined

    healed_index = (root / "index.csv").read_text(encoding="utf-8")
    assert "not-an-int" not in healed_index
    assert "../escape.css" not in healed_index
    assert "sha256=zzz" not in healed_index
    assert "ok.css" in healed_index
    assert "healed" in [event["kind"] for event in first.status()["history"]]

    # Next startup reads the repaired index and is healthy by itself.
    second = ReleaseManager(root, server_id="healer-2")
    assert second.status()["invalid_rows"] == []
    assert read_asset(second, "ok.css")[0] == b"ok"


def test_auto_heal_disabled_keeps_bad_rows_but_valid_rows_still_serve(tmp_path):
    root = tmp_path / "noheal"
    content = root / "releases" / "fixture"
    content.mkdir(parents=True)
    (content / "good.css").write_text("good", encoding="utf-8")
    (root / "index.csv").write_text(
        "# layout=versioned\n# version=fixture\n# content_root=releases/fixture\n"
        "path,file,content_type,cache_timeout,checksum\n"
        "good.css,good.css,,,\n"
        "bad.css,bad.css,,nope,\n",
        encoding="utf-8",
    )

    manager = ReleaseManager(root, auto_heal=False, server_id="strict")
    assert len(manager.status()["invalid_rows"]) == 1
    assert read_asset(manager, "good.css")[0] == b"good"
    # The on-disk index was not rewritten.
    assert "nope" in (root / "index.csv").read_text(encoding="utf-8")


def test_jsonl_bad_rows_self_heal_and_good_row_serves(tmp_path):
    root = tmp_path / "jsonl"
    (root / "releases" / "unknown").mkdir(parents=True)
    (root / "releases" / "unknown" / "ok.css").write_text("json-ok", encoding="utf-8")
    index_path = root / "index.jsonl"
    index_path.write_text(
        '{"path": "ok.css"}\n{"path": "bad.css", "cache_timeout": "bogus"}\n{broken\n',
        encoding="utf-8",
    )

    manager = ReleaseManager(root, index_path=index_path, server_id="json")
    assert len(manager.status()["invalid_rows"]) == 2
    assert read_asset(manager, "ok.css")[0] == b"json-ok"

    restarted = ReleaseManager(root, index_path=index_path, server_id="json-2")
    assert restarted.status()["invalid_rows"] == []
    assert read_asset(restarted, "ok.css")[0] == b"json-ok"


# ---------------------------------------------------------------------------
# Audit / observability view
# ---------------------------------------------------------------------------


def test_status_exposes_rotation_history_and_server_observations(tmp_path):
    root = tmp_path / "audit"
    manager = ReleaseManager(root, server_id="auditor")
    manager.publish("v1", {"style.css": CSS_V1.encode()})
    manager.publish("v2", {"style.css": CSS_V2.encode()})
    manager.resolve("style.css")

    status = manager.status()
    assert status["version"] == "v2"
    assert status["layout"] == "versioned"
    assert status["row_count"] == 1
    assert status["server_id"] == "auditor"
    assert status["servers"][0]["server_id"] == "auditor"
    assert status["servers"][0]["version"] == "v2"
    kinds_versions = [
        (event["kind"], event.get("version")) for event in status["history"]
    ]
    assert ("published", "v1") in kinds_versions
    assert ("published", "v2") in kinds_versions
    assert status["quarantine_dir"].endswith("quarantine")


# ---------------------------------------------------------------------------
# WSGI middleware end-to-end
# ---------------------------------------------------------------------------


def test_middleware_serves_switch_over_same_url_with_headers(tmp_path):
    manager = make_manager(tmp_path, name="web")
    manager.publish("v1", {"css/style.css": CSS_V1.encode(), "img/logo.png": PNG_V1})
    client, _ = make_client(manager)

    response = client.get("/static/css/style.css")
    assert response.status_code == 200
    assert response.data == CSS_V1.encode()
    assert response.headers["Content-Type"].startswith("text/css")
    assert response.headers["X-Release-Version"] == "v1"
    assert response.headers["X-Release-Layout"] == "versioned"
    etag_v1 = response.headers["ETag"]
    assert etag_v1

    image = client.get("/static/img/logo.png")
    assert image.status_code == 200
    assert image.data == PNG_V1
    assert image.headers["Content-Type"] == "image/png"

    # Unmapped paths under the prefix and paths outside it fall through.
    missing = client.get("/static/css/missing.css")
    assert missing.status_code == 404
    outside = client.get("/css/style.css")
    assert outside.status_code == 404

    manager.publish("v2", {"css/style.css": CSS_V2.encode(), "img/logo.png": PNG_V2})
    switched = client.get("/static/css/style.css")
    assert switched.status_code == 200
    assert switched.data == CSS_V2.encode()
    assert switched.headers["X-Release-Version"] == "v2"
    assert switched.headers["ETag"] != etag_v1


def test_middleware_conditional_requests_track_switch(tmp_path):
    manager = make_manager(tmp_path)
    manager.publish("v1", {"style.css": CSS_V1.encode()})
    client, _ = make_client(manager)

    first = client.get("/static/style.css")
    etag_v1 = first.headers["ETag"]

    # Current validator revalidates to 304.
    unchanged = client.get("/static/style.css", headers={"If-None-Match": etag_v1})
    assert unchanged.status_code == 304

    manager.publish("v2", {"style.css": CSS_V2.encode()})
    # The old validator no longer matches after the whole-set switch.
    stale = client.get("/static/style.css", headers={"If-None-Match": etag_v1})
    assert stale.status_code == 200
    assert stale.data == CSS_V2.encode()
    assert stale.headers["X-Release-Version"] == "v2"

    new_etag = stale.headers["ETag"]
    revalidated = client.get("/static/style.css", headers={"If-None-Match": new_etag})
    assert revalidated.status_code == 304


def test_status_endpoint_json_and_html(tmp_path):
    manager = make_manager(tmp_path)
    manager.publish("v1", {"style.css": CSS_V1.encode()})
    manager.publish("v2", {"style.css": CSS_V2.encode()})
    client, _ = make_client(manager)

    response = client.get("/_release/status")
    assert response.status_code == 200
    assert response.headers["Content-Type"].startswith("application/json")
    status = json.loads(response.data)
    assert status["version"] == "v2"
    assert [event["version"] for event in status["history"]] == ["v1", "v2"]

    page = client.get("/_release/status?format=html")
    assert page.status_code == 200
    assert page.headers["Content-Type"].startswith("text/html")
    text = page.data.decode("utf-8")
    assert "Rotation history" in text
    assert "v2" in text
    assert manager.server_id in text


def test_two_middleware_servers_share_index_end_to_end(tmp_path):
    root = tmp_path / "fleet"
    manager_a = ReleaseManager(root, server_id="web-a")
    manager_b = ReleaseManager(root, server_id="web-b")
    client_a = BufferedClient(ReleaseMiddleware(NotFound(), manager_a))
    client_b = BufferedClient(ReleaseMiddleware(NotFound(), manager_b))

    manager_a.publish("v1", {"css/style.css": CSS_V1.encode()})
    assert client_a.get("/static/css/style.css").data == CSS_V1.encode()
    assert client_b.get("/static/css/style.css").data == CSS_V1.encode()

    manager_a.publish("v2", {"css/style.css": CSS_V2.encode()})
    assert client_a.get("/static/css/style.css").data == CSS_V2.encode()
    assert client_b.get("/static/css/style.css").data == CSS_V2.encode()

    status = json.loads(client_b.get("/_release/status").data)
    observed = {server["server_id"]: server["version"] for server in status["servers"]}
    assert observed == {"web-a": "v2", "web-b": "v2"}


def test_middleware_serves_404_instead_of_500_for_missing_files(tmp_path):
    root = tmp_path / "broken"
    atomic_write_text(
        root / "index.csv",
        render_index(
            version="ghost",
            layout="versioned",
            rows=[AssetRow("missing.css")],
            content_root="releases/ghost",
        ),
    )
    manager = ReleaseManager(root, recover=False, server_id="broken")
    client, _ = make_client(manager)

    response = client.get("/static/missing.css")
    assert response.status_code == 404


def test_create_release_app_factory(tmp_path):
    app = create_release_app(str(tmp_path / "factory"), server_id="factory-1")
    app.manager.publish("v1", {"style.css": CSS_V1.encode()})
    client = BufferedClient(app)

    response = client.get("/static/style.css")
    assert response.status_code == 200
    assert response.data == CSS_V1.encode()
    assert client.get("/_release/status").status_code == 200
