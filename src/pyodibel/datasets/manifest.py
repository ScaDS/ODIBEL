"""
Dataset metadata kept in a ``.odibel`` directory.

Default layout, when ``ODIBEL_DATA`` is unset (both roots are ``data``)::

    data/<dataset_id>/
      <payload files>              # not in Git; local copy or symlink
      .odibel/
        dataset.yaml               # identity, lineage, recipe, contract
        files.sha256               # ``sha256sum`` format, paths relative to <dataset_id>
        stats.json                 # optional measured statistics

With ``ODIBEL_DATA`` set, ``.odibel`` stays under ``$ODIBEL_METADATA/<dataset_id>``
(default ``data/<dataset_id>``) and the payload is read from
``$ODIBEL_DATA/<dataset_id>``. Checksums stay relative to that dataset id.
A directory that is not under the metadata root keeps its payload beside ``.odibel``.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

META_DIR = ".odibel"
MANIFEST_FILE = "dataset.yaml"
CHECKSUM_FILE = "files.sha256"
STATS_FILE = "stats.json"

METADATA_ENV = "ODIBEL_METADATA"
DATA_ENV = "ODIBEL_DATA"
DEFAULT_ROOT = "data"

SCHEMA_VERSION = "0.1"
REQUIRED_KEYS = ("odibel", "id", "title", "status", "kind", "license")
STATUSES = ("draft", "published", "deprecated")

_CHUNK = 1 << 20


def _env_path(name: str) -> Path | None:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return None
    return Path(raw).expanduser()


def metadata_root() -> Path:
    """Root of ``<dataset_id>/.odibel`` directories. Defaults to ``data``."""
    return _env_path(METADATA_ENV) or Path(DEFAULT_ROOT)


def data_root() -> Path:
    """Root of ``<dataset_id>/<payload>``. Defaults to :func:`metadata_root`."""
    return _env_path(DATA_ENV) or metadata_root()


def payload_dir(metadata_dir: str | Path) -> Path:
    """Directory that holds the payload files for a metadata directory.

    ``metadata_dir`` is ``$ODIBEL_METADATA/<dataset_id>`` (default ``data/<dataset_id>``).
    When ``ODIBEL_DATA`` is set and ``metadata_dir`` is directly under the metadata
    root, the payload is ``$ODIBEL_DATA/<dataset_id>``. Otherwise the payload is
    ``metadata_dir`` itself.
    """
    metadata_dir = Path(metadata_dir)
    if _env_path(DATA_ENV) is None:
        return metadata_dir
    try:
        relative = metadata_dir.resolve().relative_to(metadata_root().resolve())
    except (OSError, ValueError):
        return metadata_dir
    if len(relative.parts) != 1:
        return metadata_dir
    return data_root() / relative.parts[0]


@dataclass
class DatasetManifest:
    root: Path
    data: dict[str, Any]

    @property
    def id(self) -> str:
        return str(self.data["id"])

    @property
    def meta_dir(self) -> Path:
        return self.root / META_DIR

    def write(self) -> Path:
        self.meta_dir.mkdir(parents=True, exist_ok=True)
        path = self.meta_dir / MANIFEST_FILE
        with path.open("w", encoding="utf-8") as handle:
            yaml.safe_dump(self.data, handle, sort_keys=False, allow_unicode=True, width=100)
        return path

    @classmethod
    def load(cls, root: str | Path) -> DatasetManifest:
        root = Path(root)
        path = root / META_DIR / MANIFEST_FILE
        with path.open(encoding="utf-8") as handle:
            data = yaml.safe_load(handle) or {}
        if not isinstance(data, dict):
            raise ValueError(f"{path}: expected a mapping")
        return cls(root=root, data=data)

    def validate(self) -> list[str]:
        problems = [f"missing key: {key}" for key in REQUIRED_KEYS if key not in self.data]
        status = self.data.get("status")
        if status is not None and status not in STATUSES:
            problems.append(f"invalid status: {status} (expected one of {', '.join(STATUSES)})")
        for i, parent in enumerate(self.data.get("derived_from") or []):
            if not isinstance(parent, dict) or not parent.get("id") or not parent.get("sha256"):
                problems.append(f"derived_from[{i}]: needs id and sha256")
        return problems


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while chunk := handle.read(_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def payload_files(root: str | Path) -> list[str]:
    """Relative paths of payload files under ``root``, following symlinks.

    Directories whose names start with ``.`` (``.odibel``, ``.otherpreo``, ...)
    are omitted at every level.
    """
    root = Path(root)
    found: list[str] = []
    for dirpath, dirnames, filenames in os.walk(root, followlinks=True):
        dirnames[:] = [d for d in dirnames if not d.startswith(".")]
        rel_dir = Path(dirpath).relative_to(root)
        for name in filenames:
            found.append((rel_dir / name).as_posix())
    return sorted(found)


def read_checksums(root: str | Path, path: str | Path | None = None) -> dict[str, str]:
    """Parse ``files.sha256`` of ``root``, or another file list in the same format."""
    path = Path(path) if path is not None else Path(root) / META_DIR / CHECKSUM_FILE
    checksums: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        digest, name = line.split(maxsplit=1)
        checksums[name.lstrip("*")] = digest
    return checksums


def dataset_digest(root: str | Path) -> str:
    """sha256 of ``files.sha256``; identifies a multi-file payload in ``derived_from``."""
    return sha256_file(Path(root) / META_DIR / CHECKSUM_FILE)


def write_checksum_file(path: str | Path, checksums: dict[str, str]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [f"{checksums[name]}  {name}\n" for name in sorted(checksums)]
    path.write_text("".join(lines), encoding="utf-8")


def write_checksums(root: str | Path) -> dict[str, str]:
    """Hash the payload of ``root`` and write ``.odibel/files.sha256`` there.

    The payload directory is :func:`payload_dir`. Paths in the checksum file
    stay relative to the dataset id.
    """
    root = Path(root)
    payload = payload_dir(root)
    if not payload.is_dir():
        raise FileNotFoundError(f"payload directory not found: {payload}")
    checksums = {name: sha256_file(payload / name) for name in payload_files(payload)}
    write_checksum_file(root / META_DIR / CHECKSUM_FILE, checksums)
    return checksums


@dataclass
class VerifyReport:
    dataset_id: str | None
    problems: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)
    mismatched: list[str] = field(default_factory=list)
    unlisted: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not (self.problems or self.missing or self.mismatched or self.unlisted)


def verify(root: str | Path, *, metadata_only: bool = False) -> VerifyReport:
    """
    Check the manifest and, unless ``metadata_only``, the payload checksums.

    ``metadata_only`` is for checkouts without the payload: it validates
    ``dataset.yaml`` and that ``files.sha256`` is readable.
    """
    root = Path(root)
    try:
        manifest = DatasetManifest.load(root)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        return VerifyReport(dataset_id=None, problems=[f"manifest: {exc}"])

    report = VerifyReport(dataset_id=manifest.data.get("id"), problems=manifest.validate())
    try:
        expected = read_checksums(root)
    except (OSError, ValueError) as exc:
        report.problems.append(f"checksums: {exc}")
        return report
    if metadata_only:
        return report

    payload = payload_dir(root)
    if not payload.is_dir():
        report.problems.append(f"payload directory not found: {payload}")
        return report

    present = set(payload_files(payload))
    for name, digest in expected.items():
        if name not in present:
            report.missing.append(name)
        elif sha256_file(payload / name) != digest:
            report.mismatched.append(name)
    report.unlisted = sorted(present - set(expected))
    return report
