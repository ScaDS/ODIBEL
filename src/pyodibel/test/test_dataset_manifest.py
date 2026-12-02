"""Tests for .odibel dataset metadata."""

from __future__ import annotations

from pathlib import Path

import pytest
from click.testing import CliRunner

from pyodibel.cli.main import cli
from pyodibel.datasets.manifest import (
    DATA_ENV,
    METADATA_ENV,
    DatasetManifest,
    payload_dir,
    payload_files,
    read_checksums,
    verify,
    write_checksums,
)

MANIFEST = """\
odibel: "0.1"
id: example-mini
title: Example minidump
status: draft
kind: rdf-ntriples
license: CC0-1.0
derived_from:
  - id: example-full
    sha256: abc123
"""


def _dataset(tmp_path: Path) -> Path:
    root = tmp_path / "example-mini"
    (root / ".odibel").mkdir(parents=True)
    (root / ".odibel" / "dataset.yaml").write_text(MANIFEST, encoding="utf-8")
    (root / "data.nt").write_text("<http://ex/s> <http://ex/p> <http://ex/o> .\n", encoding="utf-8")
    (root / "seeds").mkdir()
    (root / "seeds" / "seeds.txt").write_text("<http://ex/s>\n", encoding="utf-8")
    return root


def test_payload_files_skip_dot_dirs_and_follow_symlinks(tmp_path: Path):
    root = _dataset(tmp_path)
    external = tmp_path / "external.nt"
    external.write_text("x\n", encoding="utf-8")
    (root / "full.nt").symlink_to(external)
    hidden = root / ".otherpreo"
    hidden.mkdir()
    (hidden / "note.txt").write_text("no\n", encoding="utf-8")
    assert payload_files(root) == ["data.nt", "full.nt", "seeds/seeds.txt"]


def test_split_root_reads_payload_from_odibel_data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    meta_root = tmp_path / "repo" / "data"
    store = tmp_path / "store"
    dataset = meta_root / "example-mini"
    (dataset / ".odibel").mkdir(parents=True)
    (dataset / ".odibel" / "dataset.yaml").write_text(MANIFEST, encoding="utf-8")
    (dataset / "local-only.txt").write_text("not the payload\n", encoding="utf-8")
    payload = store / "example-mini"
    payload.mkdir(parents=True)
    (payload / "data.nt").write_text("<http://ex/s> <http://ex/p> <http://ex/o> .\n", encoding="utf-8")
    (payload / ".otherpreo").mkdir()
    (payload / ".otherpreo" / "note.txt").write_text("no\n", encoding="utf-8")
    monkeypatch.setenv(METADATA_ENV, str(meta_root))
    monkeypatch.setenv(DATA_ENV, str(store))

    assert payload_dir(dataset) == payload
    checksums = write_checksums(dataset)
    assert list(checksums) == ["data.nt"]
    assert verify(dataset).ok

    (payload / "data.nt").write_text("changed\n", encoding="utf-8")
    report = verify(dataset)
    assert report.mismatched == ["data.nt"]


def test_directory_outside_metadata_root_keeps_its_payload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    root = _dataset(tmp_path)
    monkeypatch.setenv(DATA_ENV, str(tmp_path / "store"))
    assert payload_dir(root) == root
    checksums = write_checksums(root)
    assert set(checksums) == {"data.nt", "seeds/seeds.txt"}
    assert verify(root).ok


def test_missing_payload_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    meta_root = tmp_path / "data"
    dataset = meta_root / "example-mini"
    (dataset / ".odibel").mkdir(parents=True)
    (dataset / ".odibel" / "dataset.yaml").write_text(MANIFEST, encoding="utf-8")
    (dataset / ".odibel" / "files.sha256").write_text("abc  data.nt\n", encoding="utf-8")
    monkeypatch.setenv(METADATA_ENV, str(meta_root))
    monkeypatch.setenv(DATA_ENV, str(tmp_path / "missing-store"))

    report = verify(dataset)
    assert not report.ok
    assert any(problem.startswith("payload directory not found:") for problem in report.problems)
    with pytest.raises(FileNotFoundError, match="payload directory not found"):
        write_checksums(dataset)


def test_write_and_verify_checksums(tmp_path: Path):
    root = _dataset(tmp_path)
    checksums = write_checksums(root)
    assert read_checksums(root) == checksums
    assert verify(root).ok


def test_verify_reports_changed_missing_and_unlisted_files(tmp_path: Path):
    root = _dataset(tmp_path)
    write_checksums(root)
    (root / "data.nt").write_text("changed\n", encoding="utf-8")
    (root / "seeds" / "seeds.txt").unlink()
    (root / "extra.txt").write_text("new\n", encoding="utf-8")

    report = verify(root)
    assert not report.ok
    assert report.mismatched == ["data.nt"]
    assert report.missing == ["seeds/seeds.txt"]
    assert report.unlisted == ["extra.txt"]


def test_verify_metadata_only_ignores_absent_payload(tmp_path: Path):
    root = _dataset(tmp_path)
    write_checksums(root)
    (root / "data.nt").unlink()
    assert verify(root, metadata_only=True).ok
    assert not verify(root).ok


def test_manifest_validation(tmp_path: Path):
    root = _dataset(tmp_path)
    (root / ".odibel" / "dataset.yaml").write_text(
        "odibel: '0.1'\nid: x\nstatus: final\nderived_from: [{id: y}]\n", encoding="utf-8"
    )
    problems = DatasetManifest.load(root).validate()
    assert "missing key: title" in problems
    assert any(p.startswith("invalid status: final") for p in problems)
    assert "derived_from[0]: needs id and sha256" in problems


def test_cli_hash_and_verify(tmp_path: Path):
    root = _dataset(tmp_path)
    runner = CliRunner()
    assert runner.invoke(cli, ["data", "verify", str(root)]).exit_code == 1
    assert runner.invoke(cli, ["data", "hash", str(root)]).exit_code == 0
    result = runner.invoke(cli, ["data", "verify", str(root)])
    assert result.exit_code == 0
    assert "ok      example-mini" in result.output
