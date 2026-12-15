"""End-to-end build of a KGI-Bench domain variant on a small synthetic pool (#29)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from resources.text2kgbench.kgi_domain import build

DBO = "http://dbpedia.org/ontology/"
DBR = "http://dbpedia.org/resource/"
TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
LABEL = "http://www.w3.org/2000/01/rdf-schema#label"

MAPPING = """
schema: odibel.json-mapping/v1
root_class: http://dbpedia.org/ontology/MeanOfTransportation
document_per: root_class
max_nesting_depth: 1
predicate_namespace: http://dbpedia.org/ontology/
label_predicate: http://www.w3.org/2000/01/rdf-schema#label
predicates:
  manufacturer: {mode: nest}
  country: {mode: nest}
  successor: {mode: reference}
  length: {mode: value}
"""


def _pool(path: Path, vehicles: int = 100) -> None:
    lines = []
    for company in range(5):
        c = f"<{DBR}Company_{company}>"
        lines += [f'{c} <{TYPE}> <{DBO}Organisation> .', f'{c} <{LABEL}> "Company {company}"@en .',
                  f"{c} <{DBO}country> <{DBR}Land> ."]
    lines += [f"<{DBR}Land> <{TYPE}> <{DBO}Country> .", f'<{DBR}Land> <{LABEL}> "Land"@en .']
    for i in range(vehicles):
        v = f"<{DBR}Vehicle_{i}>"
        lines += [f"{v} <{TYPE}> <{DBO}MeanOfTransportation> .", f'{v} <{LABEL}> "Vehicle {i}"@en .',
                  f"{v} <{DBO}manufacturer> <{DBR}Company_{i % 5}> .",
                  f'{v} <{DBO}length> "{i}.5"^^<http://www.w3.org/2001/XMLSchema#double> .',
                  f"{v} <{DBO}successor> <{DBR}Vehicle_{(i + 1) % vehicles}> ."]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


@pytest.fixture
def inputs(tmp_path: Path) -> tuple[Path, Path]:
    pool, mapping = tmp_path / "pool.nt", tmp_path / "mapping.yaml"
    _pool(pool)
    mapping.write_text(MAPPING)
    return pool, mapping


@pytest.mark.parametrize("scope", ["seeds", "reachable"])
def test_every_split_has_reference_seed_sources_and_expressible_gold(inputs, tmp_path, scope):
    pool, mapping = inputs
    out = tmp_path / f"out-{scope}"
    report = build(pool, mapping, out, scope=scope, subset_size=25, max_hops=1)
    assert len(report["splits"]) == 4
    for i in range(4):
        split = out / f"split_{i}"
        for rel in ("kg/reference/data.nt", "kg/seed/data.nt", "sources/rdf/data.nt", "sources/rdf/meta/expressible.nt",
                    "sources/json/meta/provenance.json", "sources/json/meta/verified_links.csv",
                    "sources/json/meta/verified_relation_matches.json", "sources/json/meta/expressible.nt"):
            assert (split / rel).is_file(), rel
    for row in report["splits"]:
        assert row["json"]["unmatched_paths"] == 0
        assert row["rdf"]["share_without_type"] == 1.0
        assert row["json"]["share_without_type"] == 1.0
    assert json.loads((out / "coverage.json").read_text())["scope"] == scope


def test_scope_decides_the_vehicle_to_vehicle_links(inputs, tmp_path):
    pool, mapping = inputs
    seeds = build(pool, mapping, tmp_path / "s", scope="seeds", subset_size=25, max_hops=1)
    reachable = build(pool, mapping, tmp_path / "r", scope="reachable", subset_size=25, max_hops=1)
    links = lambda r: sum(row["root_to_root_links"] for row in r["splits"])
    assert links(seeds) < links(reachable)


def test_successors_are_labels_and_manufacturers_are_nested(inputs, tmp_path):
    pool, mapping = inputs
    out = tmp_path / "out"
    build(pool, mapping, out, scope="reachable", subset_size=25, max_hops=1)
    documents = [json.loads(p.read_text()) for p in (out / "split_0/sources/json/data").glob("*.json")]
    # vehicles reached in one hop have no successor of their own; where present it is a label
    assert sum("successor" in d for d in documents) >= 25
    assert all(isinstance(d["successor"], str) for d in documents if "successor" in d)
    # the company is nested; its country is two hops from the seed, so not in the reference
    nested = [d["manufacturer"] for d in documents if "manufacturer" in d]
    assert len(nested) >= 25 and all(m["label"].startswith("Company") and "country" not in m for m in nested)


def test_rebuild_is_byte_identical(inputs, tmp_path):
    pool, mapping = inputs
    a, b = tmp_path / "a", tmp_path / "b"
    build(pool, mapping, a, scope="seeds", subset_size=25, max_hops=1)
    build(pool, mapping, b, scope="seeds", subset_size=25, max_hops=1)
    files = sorted(p.relative_to(a) for p in a.rglob("*") if p.is_file())
    assert files == sorted(p.relative_to(b) for p in b.rglob("*") if p.is_file())
    assert all((a / f).read_bytes() == (b / f).read_bytes() for f in files if f.name != "coverage.json" and f.name != "coverage.md")


def _local_names(path: Path, namespace: str) -> set[str]:
    import re

    text = path.read_text(encoding="utf-8")
    return {iri.rsplit("/", 1)[1] for iri in re.findall(r"<(%s[^>]*)>" % re.escape(namespace), text)}


def test_default_shading_shares_local_names_and_writes_no_iri_map(inputs, tmp_path):
    pool, mapping = inputs
    out = tmp_path / "plain"
    build(pool, mapping, out, scope="seeds", subset_size=25, max_hops=1)
    split = out / "split_0"
    seed = _local_names(split / "kg/seed/data.nt", "http://kg.org/resource/")
    rdf = _local_names(split / "sources/rdf/data.nt", "http://kg.org/rdf/0/resource/")
    assert seed == rdf
    assert not (split / "sources/rdf/meta/iri_map.tsv").exists()
    assert "iri_salt" not in json.loads((out / "coverage.json").read_text())


def test_salted_shading_separates_sources_and_keeps_the_gold(inputs, tmp_path):
    pool, mapping = inputs
    out = tmp_path / "salted"
    report = build(pool, mapping, out, scope="seeds", subset_size=25, max_hops=1, iri_salt="source")
    rdf = {i: _local_names(out / f"split_{i}/sources/rdf/data.nt", f"http://kg.org/rdf/{i}/resource/") for i in range(4)}
    seed = {i: _local_names(out / f"split_{i}/kg/seed/data.nt", "http://kg.org/resource/") for i in range(4)}
    assert all(seed[i].isdisjoint(rdf[i]) for i in range(4))
    assert all(rdf[a].isdisjoint(rdf[b]) for a in range(4) for b in range(a + 1, 4))
    assert seed[0] & seed[1]  # seed entities keep one IRI across splits
    assert all(row["rdf"]["share_without_type"] == 1.0 for row in report["splits"])
    rows = (out / "split_0/sources/rdf/meta/iri_map.tsv").read_text().splitlines()
    assert rows[0] == "shaded_iri\toriginal_iri" and len(rows) - 1 == len(rdf[0])
    assert report["iri_salt"] == "source"
