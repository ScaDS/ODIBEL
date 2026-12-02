"""Smoke test for the MovieKG text-split rebuild. No published payload required.

Run from the repository root:

    uv run pytest resources/movie-multi-source-kg/test_reproduce.py -q

This stays with the workflow. It is not part of the pyodibel test suite.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

GENERATE = Path(__file__).resolve().parent / "generate.py"


def _load_generate():
    spec = importlib.util.spec_from_file_location("moviekg_generate", GENERATE)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {GENERATE}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def moviekg():
    return _load_generate()


def _fixture(tmp_path: Path, moviekg) -> tuple[list[str], str]:
    """100 film URIs and abstracts. One private URI has no abstract."""
    uris = [f"http://example.org/film/{i}" for i in range(100)]
    inputs = tmp_path / "inputs"
    text = inputs / "text"
    text.mkdir(parents=True)
    for uri in uris:
        if uri.endswith("/90"):
            continue
        (text / f"{moviekg.hash_uri(uri)}.txt").write_text(f"abstract {uri}\n", encoding="utf-8")
    selection = inputs / "selections"
    selection.mkdir()
    (selection / "film_100.txt").write_text("\n".join(uris) + "\n", encoding="utf-8")
    ontology = inputs / "ontology"
    ontology.mkdir()
    (ontology / "movie-ontology.ttl").write_text("@prefix ex: <http://example.org/> .\n", encoding="utf-8")
    return uris, str(ontology / "movie-ontology.ttl")


def test_reproduce_text_bundle_matches_itself_and_detects_a_byte_change(tmp_path, moviekg, monkeypatch):
    uris, ontology = _fixture(tmp_path, moviekg)
    moviekg.INPUTS = tmp_path / "inputs"
    monkeypatch.setenv("ONTOLOGY_PATH", ontology)

    first = tmp_path / "out1"
    report = moviekg.reproduce_text_bundle(first, "small")
    assert sum(split["missing"] for split in report["splits"]) == 1
    assert sum(split["text"] for split in report["splits"]) == 99
    assert (first / "ontology.ttl").read_text(encoding="utf-8").startswith("@prefix ex:")

    master = [
        line.strip()
        for line in (first / "entities" / "master_entities.csv").read_text(encoding="utf-8").splitlines()
        if line.strip() and line.strip() != "entity_id"
    ]
    assert master == uris

    subsets = moviekg.build_exact_subsets(uris, moviekg.NUM_SUBSETS, moviekg.OVERLAP_RATIO, 25)
    overlaps = []
    for idx, subset in enumerate(subsets):
        index = [
            line.strip()
            for line in (first / f"split_{idx}" / "index" / "entities.csv").read_text(encoding="utf-8").splitlines()
            if line.strip() and line.strip() != "entity_id"
        ]
        assert set(index) == set(subset)
        assert len(index) == 25
        for other in subsets[idx + 1 :]:
            overlaps.append(len(set(subset) & set(other)))
    assert overlaps == [1, 1, 1, 1, 1, 1]

    second = tmp_path / "out2"
    compared = moviekg.reproduce_text_bundle(second, "small", first)
    assert all(
        split["index_equal"] and split["text_names_equal"] and split["text_byte_mismatches"] == 0
        for split in compared["splits"]
    )

    victim = next((first / "split_0" / "sources" / "text" / "data").glob("*.txt"))
    victim.write_text(victim.read_text(encoding="utf-8") + "changed\n", encoding="utf-8")
    third = tmp_path / "out3"
    changed = moviekg.reproduce_text_bundle(third, "small", first)
    assert sum(split["text_byte_mismatches"] for split in changed["splits"]) == 1
    assert all(split["index_equal"] for split in changed["splits"])
