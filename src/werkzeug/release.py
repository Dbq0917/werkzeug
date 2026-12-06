"""Atomic, shared release index for static assets.

A static release is a complete set of versioned asset files plus a single
row-based index that maps stable logical URLs (for example
``css/style.css``) to the files of one release.  The index is the only
source of truth: every server process that shares the release directory
reads the same index and picks up a switched version on its next access.

The release protocol is crash safe:

- New content is staged and verified before it is committed under
  ``releases/<version>/``.
- The active index is replaced with an atomic ``os.replace``, so readers
  never observe a half-written mapping and a switch activates the whole
  set at once.
- The previous index is kept as ``index.csv.prev``.  If a restart finds the
  active index pointing at an incomplete release (a process was killed
  mid-switch), the manager restores the previous good index or, as a
  fallback, adopts the legacy flat layout (files placed directly in one
  directory).
- Rows that cannot be parsed or validated are never silently dropped:
  the raw line is preserved in ``quarantine/`` while the valid rows are
  rewritten into a clean index, so the mapping heals itself on the next
  start.
- Every switch, rollback, flat adoption and healing step is appended to
  ``ledger.jsonl`` and exposed through :meth:`ReleaseManager.status`,
  together with the version each shared-index server is currently
  serving.

The WSGI layer is :class:`werkzeug.middleware.release.ReleaseMiddleware`.

.. versionadded:: 3.2
"""

from __future__ import annotations

import csv
import dataclasses
import datetime as dt
import hashlib
import io
import json
import logging
import mimetypes
import os
import re
import shutil
import tempfile
import threading
import typing as t
import uuid
from pathlib import Path

from .security import safe_join

logger = logging.getLogger("werkzeug.release")

INDEX_MAGIC = "# werkzeug-release-index/1"
INDEX_FILENAME = "index.csv"
INDEX_JSONL_FILENAME = "index.jsonl"
PREV_INDEX_FILENAME = "index.csv.prev"
LEDGER_FILENAME = "ledger.jsonl"
RELEASES_DIRNAME = "releases"
FLAT_DIRNAME = "flat"
STAGING_DIRNAME = "staging"
QUARANTINE_DIRNAME = "quarantine"
SERVERS_DIRNAME = os.path.join("state", "servers")

_KNOWN_COLUMNS: tuple[str, ...] = (
    "path",
    "file",
    "content_type",
    "cache_timeout",
    "checksum",
    "version",
)
_META_COLUMNS: tuple[str, ...] = ("layout", "version", "content_root", "generated_at")
_CHECKSUM_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SERVER_ID_RE = re.compile(r"[^A-Za-z0-9_.-]+")


class ReleaseError(Exception):
    """Base class for release index errors."""


class ReleaseIndexError(ReleaseError):
    """The index file cannot be parsed as a release mapping."""


class ReleaseIncomplete(ReleaseError):
    """A release set is missing files referenced by its index."""


class ReleaseUnavailable(ReleaseError):
    """No usable index, previous release or flat layout could be recovered."""


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def utcnow_iso() -> str:
    return utcnow().isoformat(timespec="seconds").replace("+00:00", "Z")


def normalize_relative_path(value: str) -> str:
    """Normalize a URL-relative or mapping-relative path to POSIX form.

    Leading slashes and empty segments are removed.  Any ``..`` segment is
    rejected so a mapping row cannot escape its content root.
    """
    if value is None:
        raise ReleaseIndexError("path is empty")
    text = str(value).replace("\\", "/").strip()
    while text.startswith("/"):
        text = text[1:]
    parts: list[str] = []
    for part in text.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            raise ReleaseIndexError(f"path escapes the content root: {value!r}")
        parts.append(part)
    if not parts:
        raise ReleaseIndexError(f"path is empty: {value!r}")
    return "/".join(parts)


def sanitize_server_id(server_id: str) -> str:
    cleaned = _SERVER_ID_RE.sub("-", str(server_id)).strip("-")
    return cleaned or f"server-{uuid.uuid4().hex[:8]}"


def sha256_file(path: os.PathLike[str] | str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _fsync_directory(directory: str | Path) -> None:
    try:
        descriptor = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)


def atomic_write_text(path: os.PathLike[str] | str, text: str) -> None:
    """Write text to ``path`` via a same-directory temp file and rename."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(
        prefix=f".{target.name}.tmp-", dir=target.parent
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        _fsync_directory(target.parent)
    except BaseException:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


def atomic_write_bytes(path: os.PathLike[str] | str, data: bytes) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(
        prefix=f".{target.name}.tmp-", dir=target.parent
    )
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        _fsync_directory(target.parent)
    except BaseException:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


@dataclasses.dataclass(frozen=True)
class InvalidRow:
    """A raw index row that could not be accepted."""

    raw: str
    reason: str
    line_number: int
    source: str


@dataclasses.dataclass(frozen=True)
class AssetRow:
    """One logical URL to physical file mapping."""

    path: str
    file: str = ""
    content_type: str | None = None
    cache_timeout: int | None = None
    checksum: str | None = None
    version: str | None = None
    extra: dict[str, str] = dataclasses.field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.file:
            object.__setattr__(self, "file", self.path)


@dataclasses.dataclass
class ParsedIndex:
    format: str
    meta: dict[str, str]
    rows: list[AssetRow]
    invalid: list[InvalidRow]


@dataclasses.dataclass
class IndexSnapshot:
    version: str
    layout: str
    rows: tuple[AssetRow, ...]
    path_to_row: dict[str, AssetRow]
    source_path: str
    loaded_at: dt.datetime
    mtime_ns: int | None = None
    size: int | None = None
    format: str = "csv"
    content_root: str | None = None
    invalid: tuple[InvalidRow, ...] = ()
    healed: bool = False

    @classmethod
    def empty(cls, source_path: str) -> IndexSnapshot:
        return cls(
            version="",
            layout="empty",
            rows=(),
            path_to_row={},
            source_path=source_path,
            loaded_at=utcnow(),
        )


@dataclasses.dataclass(frozen=True)
class ResolvedAsset:
    path: Path
    row: AssetRow
    content_type: str
    cache_timeout: int | None
    mtime: dt.datetime
    size: int
    version: str
    layout: str


@dataclasses.dataclass(frozen=True)
class Release:
    version: str
    layout: str
    row_count: int
    index_path: str
    event: dict[str, t.Any]


def _row_from_values(
    *,
    values: dict[str, t.Any],
    raw: str,
    line_number: int,
    source: str,
) -> tuple[AssetRow | None, InvalidRow | None]:
    def text(key: str) -> str:
        value = values.get(key)
        if value is None:
            return ""
        if isinstance(value, list):
            return ""
        return str(value).strip()

    path_raw = text("path")
    if not path_raw:
        return None, InvalidRow(raw, "missing required 'path'", line_number, source)
    try:
        path = normalize_relative_path(path_raw)
    except ReleaseIndexError as exc:
        return None, InvalidRow(raw, str(exc), line_number, source)

    file_raw = text("file")
    if file_raw:
        try:
            file_path = normalize_relative_path(file_raw)
        except ReleaseIndexError as exc:
            return None, InvalidRow(raw, f"invalid 'file': {exc}", line_number, source)
    else:
        # A mapping that only names the logical path places the file at the
        # same relative location inside the release content root.
        file_path = path

    cache_timeout: int | None = None
    timeout_raw = text("cache_timeout")
    if timeout_raw:
        try:
            cache_timeout = int(timeout_raw)
        except ValueError:
            cache_timeout = -1
        if cache_timeout < 0:
            return None, InvalidRow(
                raw,
                f"invalid cache_timeout {timeout_raw!r}: "
                "expected a non-negative integer",
                line_number,
                source,
            )

    checksum: str | None = None
    checksum_raw = text("checksum")
    if checksum_raw:
        if not _CHECKSUM_RE.match(checksum_raw):
            return None, InvalidRow(
                raw,
                "invalid checksum: expected 'sha256:<64 lowercase hex chars>'",
                line_number,
                source,
            )
        checksum = checksum_raw.lower()

    content_type = text("content_type") or None
    version = text("version") or None
    extra = {
        key: str(value).strip()
        for key, value in values.items()
        if key not in _KNOWN_COLUMNS
        and value not in (None, "")
        and not isinstance(value, list)
    }
    return (
        AssetRow(
            path=path,
            file=file_path,
            content_type=content_type,
            cache_timeout=cache_timeout,
            checksum=checksum,
            version=version,
            extra=extra,
        ),
        None,
    )


def parse_index_text(text: str, *, source: str = "<index>") -> ParsedIndex:
    """Parse a row-based release index.

    The canonical format is a CSV file with a header row and optional
    ``# key=value`` metadata comments.  A JSON Lines file (one JSON object
    per line) is accepted as well.  Unrecognized or invalid rows are
    returned as :class:`InvalidRow` instead of aborting the whole mapping.
    """
    raw_lines = text.splitlines()
    meta: dict[str, str] = {}
    data_lines: list[tuple[int, str]] = []

    for line_number, raw in enumerate(raw_lines, start=1):
        stripped = raw.strip()
        if not stripped:
            continue
        if stripped.startswith("#"):
            body = stripped[1:].strip()
            if body and not body.startswith("werkzeug-release-index") and "=" in body:
                key, value = body.split("=", 1)
                meta[key.strip()] = value.strip()
            continue
        data_lines.append((line_number, raw))

    rows: list[AssetRow] = []
    invalid: list[InvalidRow] = []

    if data_lines and data_lines[0][1].lstrip().startswith("{"):
        for line_number, raw in data_lines:
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError as exc:
                invalid.append(
                    InvalidRow(raw, f"invalid JSON row: {exc.msg}", line_number, source)
                )
                continue
            if not isinstance(obj, dict):
                invalid.append(
                    InvalidRow(raw, "JSON row must be an object", line_number, source)
                )
                continue
            row, error = _row_from_values(
                values=obj, raw=raw, line_number=line_number, source=source
            )
            if error is not None:
                invalid.append(error)
            elif row is not None:
                rows.append(row)
        return ParsedIndex(format="jsonl", meta=meta, rows=rows, invalid=invalid)

    if not data_lines:
        return ParsedIndex(format="csv", meta=meta, rows=[], invalid=invalid)

    reader = csv.reader(io.StringIO("\n".join(raw for _, raw in data_lines)))
    try:
        header = [column.strip() for column in next(reader)]
    except StopIteration:
        return ParsedIndex(format="csv", meta=meta, rows=[], invalid=invalid)

    if "path" not in header:
        raise ReleaseIndexError(
            f"{source}: index header must contain a 'path' column, got {header!r}"
        )

    for csv_row, (line_number, raw) in zip(reader, data_lines[1:], strict=False):
        if not csv_row or all(not cell.strip() for cell in csv_row):
            continue
        if len(csv_row) > len(header):
            invalid.append(
                InvalidRow(
                    raw,
                    f"row has {len(csv_row)} fields but header has {len(header)}",
                    line_number,
                    source,
                )
            )
            continue
        padded = csv_row + [""] * (len(header) - len(csv_row))
        values = dict(zip(header, padded, strict=True))
        row, error = _row_from_values(
            values=values, raw=raw, line_number=line_number, source=source
        )
        if error is not None:
            invalid.append(error)
        elif row is not None:
            rows.append(row)

    return ParsedIndex(format="csv", meta=meta, rows=rows, invalid=invalid)


def render_index(
    *,
    version: str,
    layout: str,
    rows: t.Iterable[AssetRow],
    fmt: str = "csv",
    content_root: str | None = None,
    generated_at: str | None = None,
) -> str:
    """Render the canonical index text for the given rows."""
    row_list = list(rows)
    stamp = generated_at or utcnow_iso()

    if fmt == "jsonl":
        lines: list[str] = []
        for row in row_list:
            obj: dict[str, t.Any] = {"path": row.path, "file": row.file}
            if row.content_type:
                obj["content_type"] = row.content_type
            if row.cache_timeout is not None:
                obj["cache_timeout"] = row.cache_timeout
            if row.checksum:
                obj["checksum"] = row.checksum
            if row.version:
                obj["version"] = row.version
            obj.update(row.extra)
            lines.append(json.dumps(obj, ensure_ascii=False, sort_keys=True))
        return "\n".join(lines) + ("\n" if lines else "")

    extra_columns: list[str] = []
    for row in row_list:
        for key in row.extra:
            if key not in _KNOWN_COLUMNS and key not in extra_columns:
                extra_columns.append(key)

    columns = ["path", "file", "content_type", "cache_timeout", "checksum"]
    columns.extend(extra_columns)
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(columns)
    for row in row_list:
        writer.writerow(
            [
                row.path,
                row.file,
                row.content_type or "",
                "" if row.cache_timeout is None else row.cache_timeout,
                row.checksum or "",
                *[row.extra.get(key, "") for key in extra_columns],
            ]
        )

    header = [
        INDEX_MAGIC,
        f"# layout={layout}",
        f"# version={version}",
    ]
    if content_root:
        header.append(f"# content_root={content_root}")
    header.append(f"# generated_at={stamp}")
    return "\n".join(header) + "\n" + buffer.getvalue()


class Ledger:
    """Append-only JSON Lines audit log of release rotations."""

    def __init__(self, path: os.PathLike[str] | str) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._seq = 0
        if self.path.exists():
            with open(self.path, encoding="utf-8") as handle:
                self._seq = sum(1 for line in handle if line.strip())

    def append(self, kind: str, **fields: t.Any) -> dict[str, t.Any]:
        with self._lock:
            self._seq += 1
            record: dict[str, t.Any] = {
                "seq": self._seq,
                "at": utcnow_iso(),
                "kind": kind,
                **fields,
            }
            line = json.dumps(record, ensure_ascii=False, sort_keys=True)
            with open(self.path, "a", encoding="utf-8") as handle:
                handle.write(line + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            return record

    def read(self) -> list[dict[str, t.Any]]:
        if not self.path.exists():
            return []
        records: list[dict[str, t.Any]] = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(record, dict):
                records.append(record)
        return records

    def tail(self, limit: int = 20) -> list[dict[str, t.Any]]:
        return self.read()[-limit:]


class ReleaseManager:
    """Owns one shared release root and resolves assets from its index.

    All server processes that serve the same static prefix point at the same
    ``root``.  The index file inside it is the shared mapping; each manager
    stat-checks it while resolving and reloads atomically when it changes,
    so a published switch is visible on the next request on every server.
    """

    def __init__(
        self,
        root: os.PathLike[str] | str,
        *,
        prefix: str = "/static",
        server_id: str | None = None,
        flat_dir: os.PathLike[str] | str | None = None,
        index_path: os.PathLike[str] | str | None = None,
        default_cache_timeout: int | None = None,
        auto_heal: bool = True,
        recovery_policy: t.Sequence[str] = ("previous", "flat"),
        observe: bool = True,
        recover: bool = True,
    ) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.prefix = prefix or "/"
        self.server_id = sanitize_server_id(
            server_id or f"server-{uuid.uuid4().hex[:8]}"
        )
        self.flat_dir = (
            Path(flat_dir) if flat_dir is not None else self.root / FLAT_DIRNAME
        )
        self.releases_dir = self.root / RELEASES_DIRNAME
        self.staging_dir = self.root / STAGING_DIRNAME
        self.quarantine_dir = self.root / QUARANTINE_DIRNAME
        self.servers_dir = self.root / SERVERS_DIRNAME
        self.ledger_path = self.root / LEDGER_FILENAME
        self.prev_index_path = self.root / PREV_INDEX_FILENAME
        self.index_path = (
            Path(index_path) if index_path is not None else self._discover_index_path()
        )
        self.default_cache_timeout = default_cache_timeout
        self.auto_heal = auto_heal
        self.recovery_policy = tuple(recovery_policy)
        self._observe_enabled = observe
        self._lock = threading.RLock()
        self.ledger = Ledger(self.ledger_path)
        self._snapshot: IndexSnapshot | None = None
        self._stat_key: tuple[int, int, int] | None = None
        self._recovery: dict[str, t.Any] | None = None

        if recover:
            self.recover()

    def _discover_index_path(self) -> Path:
        csv_index = self.root / INDEX_FILENAME
        if csv_index.exists():
            return csv_index
        jsonl_index = self.root / INDEX_JSONL_FILENAME
        if jsonl_index.exists():
            return jsonl_index
        return csv_index

    # ------------------------------------------------------------------
    # Snapshot loading and self-healing
    # ------------------------------------------------------------------

    def _content_root(self, snapshot: IndexSnapshot) -> Path:
        if snapshot.content_root:
            root_path = Path(snapshot.content_root)
            return root_path if root_path.is_absolute() else self.root / root_path
        if snapshot.layout == "flat":
            return self.flat_dir
        return self.releases_dir / snapshot.version

    def _read_snapshot_locked(self) -> IndexSnapshot:
        if not self.index_path.exists():
            return IndexSnapshot.empty(str(self.index_path))
        stat_result = self.index_path.stat()
        text = self.index_path.read_text(encoding="utf-8")
        parsed = parse_index_text(text, source=str(self.index_path))
        snapshot = IndexSnapshot(
            version=parsed.meta.get("version", "unknown"),
            layout=parsed.meta.get("layout", "versioned"),
            rows=tuple(parsed.rows),
            path_to_row={row.path: row for row in parsed.rows},
            source_path=str(self.index_path),
            loaded_at=utcnow(),
            mtime_ns=stat_result.st_mtime_ns,
            size=stat_result.st_size,
            format=parsed.format,
            content_root=parsed.meta.get("content_root") or None,
            invalid=tuple(parsed.invalid),
        )
        if parsed.invalid and self.auto_heal:
            self._heal_locked(snapshot, parsed)
            stat_result = self.index_path.stat()
            snapshot.mtime_ns = stat_result.st_mtime_ns
            snapshot.size = stat_result.st_size
            snapshot.healed = True
        return snapshot

    def _heal_locked(self, snapshot: IndexSnapshot, parsed: ParsedIndex) -> None:
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        stamp = utcnow().strftime("%Y%m%dT%H%M%S%fZ")
        quarantine_path = self.quarantine_dir / f"invalid-rows-{stamp}.log"
        with open(quarantine_path, "w", encoding="utf-8") as handle:
            for invalid in parsed.invalid:
                handle.write(
                    f"# source={invalid.source} line={invalid.line_number} "
                    f"reason={invalid.reason}\n"
                )
                handle.write(invalid.raw + "\n")

        clean_text = render_index(
            version=snapshot.version,
            layout=snapshot.layout,
            rows=snapshot.rows,
            fmt=snapshot.format if snapshot.format == "jsonl" else "csv",
            content_root=snapshot.content_root,
        )
        atomic_write_text(self.index_path, clean_text)
        self.ledger.append(
            "healed",
            invalid_rows=len(parsed.invalid),
            quarantine=str(quarantine_path),
            reasons=[invalid.reason for invalid in parsed.invalid],
        )
        logger.warning(
            "release index %s: quarantined %d invalid row(s) to %s",
            self.index_path,
            len(parsed.invalid),
            quarantine_path,
        )

    def _current_snapshot_locked(self) -> IndexSnapshot:
        if self._snapshot is None:
            snapshot = self._read_snapshot_locked()
            self._snapshot = snapshot
            self._update_stat_key(snapshot)
            self._observe_locked(snapshot)
            return snapshot
        try:
            key = self._stat_key_for(self.index_path)
        except OSError:
            key = None
        if key is not None and key == self._stat_key:
            return self._snapshot
        previous_version = self._snapshot.version
        snapshot = self._read_snapshot_locked()
        self._snapshot = snapshot
        self._update_stat_key(snapshot)
        if snapshot.version != previous_version:
            self._observe_locked(snapshot)
        return snapshot

    def _update_stat_key(self, snapshot: IndexSnapshot) -> None:
        self._stat_key = self._stat_key_for(Path(snapshot.source_path))

    @staticmethod
    def _stat_key_for(path: Path) -> tuple[int, int, int] | None:
        try:
            stat_result = path.stat()
        except OSError:
            return None
        return (stat_result.st_mtime_ns, stat_result.st_size, stat_result.st_ino)

    def reload(self) -> IndexSnapshot:
        """Force a fresh read of the shared index."""
        with self._lock:
            snapshot = self._read_snapshot_locked()
            self._snapshot = snapshot
            self._update_stat_key(snapshot)
            self._observe_locked(snapshot)
            return snapshot

    def current_snapshot(self) -> IndexSnapshot:
        with self._lock:
            return self._current_snapshot_locked()

    # ------------------------------------------------------------------
    # Completeness and crash recovery
    # ------------------------------------------------------------------

    def missing_files(self, snapshot: IndexSnapshot | None = None) -> list[str]:
        """Return the mapped files that do not exist in the content root."""
        with self._lock:
            snapshot = snapshot or self._current_snapshot_locked()
            root_dir = self._content_root(snapshot)
            missing: list[str] = []
            for row in snapshot.rows:
                target = safe_join(str(root_dir), row.file)
                if target is None or not os.path.isfile(target):
                    missing.append(row.path)
            return missing

    def _flat_files(self, directory: Path | None = None) -> list[Path]:
        flat_dir = directory or self.flat_dir
        if not flat_dir.is_dir():
            return []
        return sorted(
            (
                path
                for path in flat_dir.iterdir()
                if path.is_file() and not path.name.startswith(".")
            ),
            key=lambda path: path.name,
        )

    def _preserve_broken_index_locked(self) -> None:
        if not self.index_path.exists():
            return
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        stamp = utcnow().strftime("%Y%m%dT%H%M%S%fZ")
        destination = self.quarantine_dir / f"broken-index-{stamp}.txt"
        try:
            shutil.copy2(self.index_path, destination)
        except OSError:
            logger.exception("could not preserve broken index %s", self.index_path)

    def _restore_previous_locked(self) -> IndexSnapshot | None:
        if not self.prev_index_path.is_file():
            return None
        try:
            previous_text = self.prev_index_path.read_text(encoding="utf-8")
            parsed = parse_index_text(previous_text, source=str(self.prev_index_path))
        except (OSError, ReleaseIndexError):
            logger.exception("previous index %s is unusable", self.prev_index_path)
            return None
        previous = IndexSnapshot(
            version=parsed.meta.get("version", "unknown"),
            layout=parsed.meta.get("layout", "versioned"),
            rows=tuple(parsed.rows),
            path_to_row={row.path: row for row in parsed.rows},
            source_path=str(self.prev_index_path),
            loaded_at=utcnow(),
            format=parsed.format,
            content_root=parsed.meta.get("content_root") or None,
            invalid=tuple(parsed.invalid),
        )
        missing_previous = self._missing_files_for(previous)
        if not previous.rows or missing_previous:
            return None
        self._preserve_broken_index_locked()
        atomic_write_bytes(self.index_path, self.prev_index_path.read_bytes())
        snapshot = self._read_snapshot_locked()
        self._snapshot = snapshot
        self._update_stat_key(snapshot)
        return snapshot

    def _missing_files_for(self, snapshot: IndexSnapshot) -> list[str] | None:
        root_dir = self._content_root(snapshot)
        missing: list[str] = []
        for row in snapshot.rows:
            target = safe_join(str(root_dir), row.file)
            if target is None or not os.path.isfile(target):
                missing.append(row.path)
        return missing

    def recover(self) -> IndexSnapshot:
        """Validate the active index and recover from a half-landed release.

        The recovery order is configurable with ``recovery_policy``.  The
        default first restores ``index.csv.prev`` (the last good set) and
        then adopts the legacy flat directory.  Raises
        :class:`ReleaseUnavailable` if neither source is usable.
        """
        with self._lock:
            if not self.index_path.exists():
                if self._flat_files():
                    return self._adopt_flat_locked(
                        ledger_kind="adopt_flat", reason="legacy_layout_detected"
                    )
                snapshot = IndexSnapshot.empty(str(self.index_path))
                self._snapshot = snapshot
                self._stat_key = None
                self._recovery = {"action": "empty", "version": "", "at": utcnow_iso()}
                self._observe_locked(snapshot)
                return snapshot

            active: IndexSnapshot | None = None
            try:
                active = self._read_snapshot_locked()
            except ReleaseIndexError as exc:
                logger.warning("active index %s unreadable: %s", self.index_path, exc)
                active = None

            if active is not None:
                missing = self._missing_files_for(active)
                if not missing:
                    self._snapshot = active
                    self._update_stat_key(active)
                    self._recovery = {
                        "action": "none",
                        "version": active.version,
                        "layout": active.layout,
                        "at": utcnow_iso(),
                    }
                    self._observe_locked(active)
                    return active
                missing_count = len(missing)
                broken_version = active.version
            else:
                missing_count = -1
                broken_version = None

            self.ledger.append(
                "recovery_started",
                reason="incomplete_index",
                missing_rows=missing_count,
                version=broken_version,
            )
            logger.warning(
                "release index %s is incomplete (%s missing row(s)); recovering",
                self.index_path,
                missing_count,
            )

            for policy in self.recovery_policy:
                if policy == "previous":
                    restored = self._restore_previous_locked()
                    if restored is not None:
                        self._recovery = {
                            "action": "previous",
                            "version": restored.version,
                            "layout": restored.layout,
                            "missing_rows": missing_count,
                            "at": utcnow_iso(),
                        }
                        self.ledger.append(
                            "recovered_previous",
                            version=restored.version,
                            missing_rows=missing_count,
                        )
                        self._observe_locked(restored)
                        return restored
                elif policy == "flat":
                    if self._flat_files():
                        flat = self._adopt_flat_locked(
                            ledger_kind="adopt_flat",
                            reason="incomplete_index",
                        )
                        self._recovery = {
                            "action": "flat",
                            "version": flat.version,
                            "layout": "flat",
                            "missing_rows": missing_count,
                            "at": utcnow_iso(),
                        }
                        self.ledger.append(
                            "recovered_flat",
                            version=flat.version,
                            file_count=len(flat.rows),
                            missing_rows=missing_count,
                        )
                        self._observe_locked(flat)
                        return flat

            self._recovery = {
                "action": "failed",
                "missing_rows": missing_count,
                "at": utcnow_iso(),
            }
            raise ReleaseUnavailable(
                f"active release index {self.index_path} is incomplete and neither "
                "the previous index nor a flat layout is usable"
            )

    # ------------------------------------------------------------------
    # Publishing and legacy flat adoption
    # ------------------------------------------------------------------

    def publish(
        self,
        version: str,
        files: t.Mapping[str, bytes | str | os.PathLike[str]] | None = None,
        *,
        source_dir: os.PathLike[str] | str | None = None,
        metadata: t.Mapping[str, t.Mapping[str, t.Any]] | None = None,
        actor: str | None = None,
        note: str | None = None,
    ) -> Release:
        """Stage, verify and atomically activate a complete new version.

        :param version: Unique release identifier (``[A-Za-z0-9._-]``).
        :param files: Mapping of logical POSIX paths to file bytes or a
            source filesystem path.
        :param source_dir: Directory whose files are published (relative
            paths are used as logical paths).  Mutually exclusive with
            ``files``.
        :param metadata: Optional per-logical-path overrides such as
            ``content_type`` or ``cache_timeout``.
        """
        if not isinstance(version, str) or not _VERSION_RE.match(version):
            raise ReleaseError(
                f"invalid release version {version!r}: use letters, digits, "
                "dots, underscores and dashes"
            )

        payloads = self._collect_payloads(files, source_dir)
        if not payloads:
            raise ReleaseError(f"release {version!r} has no files to publish")
        metadata = metadata or {}

        token = uuid.uuid4().hex[:12]
        staging_dir = self.staging_dir / f"{version}-{token}"
        if staging_dir.exists():
            shutil.rmtree(staging_dir)
        staging_dir.mkdir(parents=True)

        rows: list[AssetRow] = []
        try:
            for logical_path, payload in sorted(payloads.items()):
                logical = normalize_relative_path(logical_path)
                target = safe_join(str(staging_dir), logical)
                if target is None:
                    raise ReleaseError(f"unsafe logical path {logical_path!r}")
                digest = self._write_payload(Path(target), payload)
                overrides = dict(metadata.get(logical_path, metadata.get(logical, {})))
                row, error = _row_from_values(
                    values={
                        "path": logical,
                        "file": logical,
                        "checksum": f"sha256:{digest}",
                        **overrides,
                    },
                    raw=logical,
                    line_number=0,
                    source=f"publish:{version}",
                )
                if error is not None or row is None:
                    raise ReleaseError(f"invalid metadata for {logical!r}: {error}")
                rows.append(dataclasses.replace(row, version=version))

            missing = [
                row.path
                for row in rows
                if not os.path.isfile(safe_join(str(staging_dir), row.file) or "")
            ]
            if missing:
                raise ReleaseIncomplete(
                    f"staged release {version} is missing files: {', '.join(missing)}"
                )

            self._commit_version_tree(version, staging_dir, token)

            if self.index_path.exists():
                atomic_write_bytes(self.prev_index_path, self.index_path.read_bytes())

            content_root = f"{RELEASES_DIRNAME}/{version}"
            index_text = render_index(
                version=version,
                layout="versioned",
                rows=rows,
                fmt="csv",
                content_root=content_root,
            )
            atomic_write_text(self.index_path, index_text)

            snapshot = self._read_snapshot_locked()
            with self._lock:
                self._snapshot = snapshot
                self._update_stat_key(snapshot)
                event = self.ledger.append(
                    "published",
                    version=version,
                    layout="versioned",
                    content_root=content_root,
                    rows=len(rows),
                    server_id=self.server_id,
                    actor=actor,
                    note=note,
                )
                self._recovery = {
                    "action": "published",
                    "version": version,
                    "layout": "versioned",
                    "at": utcnow_iso(),
                }
                self._observe_locked(snapshot)
            return Release(
                version=version,
                layout="versioned",
                row_count=len(rows),
                index_path=str(self.index_path),
                event=event,
            )
        except BaseException:
            shutil.rmtree(staging_dir, ignore_errors=True)
            raise

    def _collect_payloads(
        self,
        files: t.Mapping[str, bytes | str | os.PathLike[str]] | None,
        source_dir: os.PathLike[str] | str | None,
    ) -> dict[str, bytes | str | os.PathLike[str]]:
        if source_dir is not None:
            if files is not None:
                raise ReleaseError("provide either 'files' or 'source_dir', not both")
            source = Path(source_dir)
            if not source.is_dir():
                raise ReleaseError(f"source directory does not exist: {source}")
            payloads: dict[str, bytes | str | os.PathLike[str]] = {}
            for directory, _dirnames, filenames in os.walk(source):
                for name in sorted(filenames):
                    full_path = Path(directory) / name
                    relative = full_path.relative_to(source).as_posix()
                    payloads[relative] = full_path
            return payloads
        if files is None:
            raise ReleaseError("provide either 'files' or 'source_dir'")
        return dict(files)

    @staticmethod
    def _write_payload(target: Path, payload: bytes | str | os.PathLike[str]) -> str:
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(payload, (bytes, bytearray)):
            target.write_bytes(bytes(payload))
        else:
            source = Path(payload)
            if not source.is_file():
                raise ReleaseError(f"source file does not exist: {source}")
            shutil.copyfile(source, target)
        return sha256_file(target)

    def _commit_version_tree(self, version: str, staging_dir: Path, token: str) -> None:
        self.releases_dir.mkdir(parents=True, exist_ok=True)
        commit_tmp = self.releases_dir / f".{version}.tmp-{token}"
        final_dir = self.releases_dir / version
        old_backup: Path | None = None
        if commit_tmp.exists():
            shutil.rmtree(commit_tmp)
        os.rename(staging_dir, commit_tmp)
        if final_dir.exists():
            old_backup = self.releases_dir / f".{version}.old-{token}"
            if old_backup.exists():
                shutil.rmtree(old_backup)
            os.rename(final_dir, old_backup)
        try:
            os.rename(commit_tmp, final_dir)
        except BaseException:
            if old_backup is not None and old_backup.exists():
                os.rename(old_backup, final_dir)
            raise
        if old_backup is not None:
            shutil.rmtree(old_backup, ignore_errors=True)

    def adopt_flat(
        self,
        directory: os.PathLike[str] | str | None = None,
        *,
        version: str = "legacy-flat",
        ledger_kind: str = "adopt_flat",
        reason: str = "manual",
    ) -> IndexSnapshot:
        """Connect a legacy flat directory (files all in one folder).

        Every regular file becomes a mapping row whose logical path and
        physical file name default to the file name.  Optional metadata is
        filled in at resolution time (MIME type, cache defaults).
        """
        with self._lock:
            return self._adopt_flat_locked(
                directory=Path(directory) if directory is not None else None,
                version=version,
                ledger_kind=ledger_kind,
                reason=reason,
            )

    def _adopt_flat_locked(
        self,
        *,
        directory: Path | None = None,
        version: str = "legacy-flat",
        ledger_kind: str = "adopt_flat",
        reason: str = "manual",
    ) -> IndexSnapshot:
        flat_dir = directory or self.flat_dir
        flat_files = self._flat_files(flat_dir)
        if not flat_files:
            raise ReleaseUnavailable(f"no flat asset files found in {flat_dir}")

        try:
            content_root = flat_dir.relative_to(self.root).as_posix()
        except ValueError:
            content_root = str(flat_dir)

        rows = [
            AssetRow(path=path.name, file=path.name, version=version)
            for path in flat_files
        ]
        if self.index_path.exists():
            atomic_write_bytes(self.prev_index_path, self.index_path.read_bytes())

        index_text = render_index(
            version=version,
            layout="flat",
            rows=rows,
            fmt="csv",
            content_root=content_root,
        )
        atomic_write_text(self.index_path, index_text)
        snapshot = self._read_snapshot_locked()
        self._snapshot = snapshot
        self._update_stat_key(snapshot)
        self.ledger.append(
            ledger_kind,
            version=version,
            layout="flat",
            source=str(flat_dir),
            content_root=content_root,
            file_count=len(rows),
            reason=reason,
            server_id=self.server_id,
        )
        self._recovery = {
            "action": "flat",
            "version": version,
            "layout": "flat",
            "reason": reason,
            "at": utcnow_iso(),
        }
        self._observe_locked(snapshot)
        return snapshot

    # ------------------------------------------------------------------
    # Resolution and observability
    # ------------------------------------------------------------------

    def resolve(self, path: str) -> ResolvedAsset | None:
        """Resolve a logical URL-relative path to a physical asset.

        The shared index is stat-checked first, so a switch published by
        any process on the shared root is used by the next request.
        """
        with self._lock:
            snapshot = self._current_snapshot_locked()
            try:
                logical = normalize_relative_path(path)
            except ReleaseIndexError:
                return None
            row = snapshot.path_to_row.get(logical)
            if row is None:
                return None
            root_dir = self._content_root(snapshot)
            physical = safe_join(str(root_dir), row.file)
            if physical is None or not os.path.isfile(physical):
                logger.debug("release asset missing: %s -> %s", logical, row.file)
                return None
            stat_result = os.stat(physical)
            content_type = (
                row.content_type
                or mimetypes.guess_type(os.path.basename(physical))[0]
                or "application/octet-stream"
            )
            cache_timeout = (
                row.cache_timeout
                if row.cache_timeout is not None
                else self.default_cache_timeout
            )
            return ResolvedAsset(
                path=Path(physical),
                row=row,
                content_type=content_type,
                cache_timeout=cache_timeout,
                mtime=dt.datetime.fromtimestamp(stat_result.st_mtime, tz=dt.UTC),
                size=stat_result.st_size,
                version=row.version or snapshot.version,
                layout=snapshot.layout,
            )

    def _observe_locked(self, snapshot: IndexSnapshot) -> None:
        if not self._observe_enabled:
            return
        try:
            self.servers_dir.mkdir(parents=True, exist_ok=True)
            record = {
                "server_id": self.server_id,
                "pid": os.getpid(),
                "at": utcnow_iso(),
                "version": snapshot.version,
                "layout": snapshot.layout,
                "row_count": len(snapshot.rows),
                "index": os.path.basename(str(self.index_path)),
            }
            atomic_write_text(
                self.servers_dir / f"{self.server_id}.json",
                json.dumps(record, ensure_ascii=False, indent=2),
            )
        except OSError:
            logger.exception(
                "could not write server observation for %s", self.server_id
            )

    def server_states(self) -> list[dict[str, t.Any]]:
        if not self.servers_dir.is_dir():
            return []
        states: list[dict[str, t.Any]] = []
        for path in sorted(self.servers_dir.glob("*.json")):
            try:
                record = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if isinstance(record, dict):
                states.append(record)
        return states

    def orphaned_artifacts(self) -> list[str]:
        names: list[str] = []
        if self.staging_dir.is_dir():
            names.extend(
                f"staging/{path.name}"
                for path in self.staging_dir.iterdir()
                if path.is_dir()
            )
        if self.releases_dir.is_dir():
            names.extend(
                f"releases/{path.name}"
                for path in self.releases_dir.iterdir()
                if path.name.startswith(".")
            )
        return sorted(names)

    def status(self) -> dict[str, t.Any]:
        """Return the auditable state of this shared release root."""
        with self._lock:
            snapshot = self._current_snapshot_locked()
            return {
                "server_id": self.server_id,
                "prefix": self.prefix,
                "root": str(self.root),
                "index_path": str(self.index_path),
                "version": snapshot.version,
                "layout": snapshot.layout,
                "content_root": str(self._content_root(snapshot)),
                "row_count": len(snapshot.rows),
                "index_mtime": (
                    dt.datetime.fromtimestamp(
                        snapshot.mtime_ns / 1_000_000_000, tz=dt.UTC
                    ).isoformat()
                    if snapshot.mtime_ns is not None
                    else None
                ),
                "index_size": snapshot.size,
                "healed": snapshot.healed,
                "invalid_rows": [dataclasses.asdict(row) for row in snapshot.invalid],
                "quarantine_dir": str(self.quarantine_dir),
                "history": self.ledger.tail(30),
                "servers": self.server_states(),
                "orphaned_artifacts": self.orphaned_artifacts(),
                "recovery": self._recovery,
            }


def publish_release(
    root: os.PathLike[str] | str,
    version: str,
    files: t.Mapping[str, bytes | str | os.PathLike[str]] | None = None,
    *,
    source_dir: os.PathLike[str] | str | None = None,
    server_id: str | None = None,
    **manager_kwargs: t.Any,
) -> Release:
    """Convenience helper to create a manager and publish one release."""
    manager = ReleaseManager(root, server_id=server_id, **manager_kwargs)
    return manager.publish(version, files=files, source_dir=source_dir)
