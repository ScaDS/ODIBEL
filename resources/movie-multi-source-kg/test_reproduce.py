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


def test_file_inventory_levels_and_missing_files(tmp_path, moviekg):
    pub, got = tmp_path / "pub", tmp_path / "got"
    files = {
        "same.txt": ("a\nb\n", "a\nb\n"),
        "reordered.nt": (
            "<http://kg.org/resource/a> <http://kg.org/ontology/p> <http://kg.org/resource/b> .\n"
            "<http://kg.org/resource/a> <http://kg.org/ontology/q> \"x\" .\n",
            "<http://kg.org/resource/a> <http://kg.org/ontology/q> \"x\" .\n"
            "<http://kg.org/resource/a> <http://kg.org/ontology/p> <http://kg.org/resource/b> .\n",
        ),
        # Same triples, different whitespace: equal as graphs, not as lines.
        "spaced.nt": (
            "<http://kg.org/resource/a> <http://kg.org/ontology/p> \"x\" .\n",
            "<http://kg.org/resource/a>  <http://kg.org/ontology/p>  \"x\" .\n",
        ),
        # Same rows, one value quoted: equal as CSV rows, not as lines.
        "rows.csv": ("h1,h2\n1,2\n3,4\n", 'h1,h2\n"3",4\n1,2\n'),
        "doc.json": ('{"a": 1, "b": [1, 2]}', '{"b": [1, 2],\n "a": 1}'),
        "meta/provenance.json": (
            '{"/old/machine/json/abc": {"$": "x"}}',
            '{"data/moviekg-generation-inputs/json/abc": {"$": "x"}}',
        ),
        "changed.csv": ("h\n1\n", "h\n2\n"),
        "missing.nt": ("<http://a> <http://b> <http://c> .\n", None),
    }
    for name, (published, rebuilt) in files.items():
        (pub / name).parent.mkdir(parents=True, exist_ok=True)
        (pub / name).write_text(published, encoding="utf-8")
        if rebuilt is not None:
            (got / name).parent.mkdir(parents=True, exist_ok=True)
            (got / name).write_text(rebuilt, encoding="utf-8")
    (got / "extra.txt").write_text("only rebuilt\n", encoding="utf-8")

    report = moviekg.compare_file_inventory(got, pub)

    assert report["published_files"] == 8 and report["rebuilt_files"] == 8
    assert report["only_published"] == ["missing.nt"]
    assert report["only_rebuilt"] == ["extra.txt"]
    assert report["levels"] == {
        "bytes": 1, "lines": 1, "graph": 1, "rows": 1, "json": 1, "json_key_names": 1, "differs": 1,
    }
    assert report["examples"]["differs"] == ["changed.csv"]
    assert report["examples"]["json_key_names"] == ["meta/provenance.json"]


def test_rdf_namespace_is_normalised_for_graph_equivalence(tmp_path, moviekg):
    a, b = tmp_path / "a.nt", tmp_path / "b.nt"
    a.write_text("<http://kg.org/rdf/2/resource/x> <http://kg.org/rdf/2/ontology/p> \"1\" .\n", encoding="utf-8")
    b.write_text("<http://kg.org/resource/x>  <http://kg.org/ontology/p> \"1\" .\n", encoding="utf-8")
    assert moviekg.file_equivalence(a, b) == "graph"
    b.write_text("<http://kg.org/resource/x> <http://kg.org/ontology/p> \"2\" .\n", encoding="utf-8")
    assert moviekg.file_equivalence(a, b) == "differs"
