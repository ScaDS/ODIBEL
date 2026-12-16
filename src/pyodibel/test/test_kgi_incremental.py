"""Incremental evaluation bundle for a KGI-Bench domain variant (#29): target ontology,
cumulative shaded reference, seed-free gold and entity gold without the seed."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest
from rdflib import Graph, RDF, RDFS, SKOS, URIRef

from pyodibel.operations.rdf.replacer import hashed_resource_uri
from resources.text2kgbench.kgi_incremental import PreparationError, prepare, target_ontology
from resources.text2kgbench.sources import generate_sources

DBO = "http://dbpedia.org/ontology/"
DBR = "http://dbpedia.org/resource/"
KG = "http://kg.org/ontology/"
TYPE = f"<{RDF.type}>"
LABEL = f"<{RDFS.label}>"

# Per split: the one-hop reference. V0 and C0 are in split 0 (the seed). C0 returns in split 1
# with an extra type, so its entity row changes. V1 is only in split 1. V2 and V3 point to the
# seed entity C0.
REFERENCES = {
    0: [f"<{DBR}V0> {TYPE} <{DBO}MeanOfTransportation> .", f'<{DBR}V0> {LABEL} "V zero"@en .',
        f"<{DBR}V0> <{DBO}manufacturer> <{DBR}C0> .",
        f'<{DBR}V0> <{DBO}length> "4.5"^^<http://www.w3.org/2001/XMLSchema#double> .',
        f"<{DBR}C0> {TYPE} <{DBO}Organisation> .", f'<{DBR}C0> {LABEL} "C zero"@en .'],
    1: [f"<{DBR}V1> {TYPE} <{DBO}MeanOfTransportation> .", f'<{DBR}V1> {LABEL} "V one"@en .',
        f"<{DBR}V1> <{DBO}manufacturer> <{DBR}C0> .",
        f"<{DBR}C0> {TYPE} <{DBO}Organisation> .", f"<{DBR}C0> {TYPE} <{DBO}Company> .",
        f'<{DBR}C0> {LABEL} "C zero"@en .', f'<{DBR}V0> {LABEL} "V zero"@en .'],
    2: [f"<{DBR}V2> {TYPE} <{DBO}MeanOfTransportation> .", f'<{DBR}V2> {LABEL} "V two"@en .',
        f"<{DBR}V2> <{DBO}manufacturer> <{DBR}C0> ."],
    3: [f"<{DBR}V3> {TYPE} <{DBO}MeanOfTransportation> .", f'<{DBR}V3> {LABEL} "V three"@en .',
        f'<{DBR}V3> {LABEL} "Another V three"@en .', f"<{DBR}V3> <{DBO}manufacturer> <{DBR}C0> .",
        f'<{DBR}Unlabeled> <{DBO}length> "1.0"^^<http://www.w3.org/2001/XMLSchema#double> .'],
}

ONTOLOGY = """
@prefix concept: <https://example.org/ont_11/concepts#> .
@prefix relation: <https://example.org/ont_11/relations#> .
@prefix dbo: <http://dbpedia.org/ontology/> .
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
<https://example.org/ont_11> a owl:Ontology .
concept:MeanOfTransportation a owl:Class ; owl:equivalentClass dbo:MeanOfTransportation .
concept:Organisation a owl:Class ; owl:equivalentClass dbo:Organisation .
concept:Wheelbase a owl:Class .
relation:manufacturer a owl:ObjectProperty ; rdfs:label "manufacturer" ;
    rdfs:domain concept:MeanOfTransportation ; rdfs:range concept:Organisation ;
    owl:equivalentProperty dbo:manufacturer .
relation:length a owl:ObjectProperty ; rdfs:domain concept:MeanOfTransportation ;
    rdfs:range concept:number ; owl:equivalentProperty dbo:length .
relation:builder a owl:ObjectProperty ; rdfs:domain concept:MeanOfTransportation ;
    rdfs:range concept:Company ; owl:equivalentProperty dbo:builder .
relation:buildDate a owl:ObjectProperty ; rdfs:domain concept:MeanOfTransportation .
"""


def _graph(path: Path) -> Graph:
    return Graph().parse(path, format="nt")


def _subtract_plain(_kgibench: Path, graph: Path, seed: Path, output: Path) -> None:
    """Stand-in for ``kgibench prepare subtract --keep-labels --keep-types`` (see the integration test)."""
    g, s = _graph(graph), _graph(seed)
    out = Graph()
    for t in g:
        if t not in s:
            out.add(t)
    nodes = {n for t in out for n in (t[0], t[2]) if isinstance(n, URIRef)}
    for n in nodes:
        for p in (RDF.type, RDFS.label):
            for t in g.triples((n, p, None)):
                out.add(t)
    out.serialize(output, format="nt")


@pytest.fixture
def bundle(tmp_path: Path) -> Path:
    root = tmp_path / "bundle"
    union: list[str] = []
    for i, lines in REFERENCES.items():
        ref = root / f"split_{i}" / "kg" / "reference"
        ref.mkdir(parents=True)
        (ref / "data.nt").write_text("\n".join(lines) + "\n")
        union += lines
        (ref / "data_agg.nt").write_text("\n".join(sorted(set(union))) + "\n")
    generate_sources(str(root))
    for i in (1, 2, 3):  # kgi_domain.py's JSON source: documents plus an identity map in meta/
        json_root = root / f"split_{i}/sources/json"
        (json_root / "data").mkdir(parents=True)
        (json_root / "data" / f"doc{i}.json").write_text(f'{{"label": "Vehicle {i}", "length": "{i}.5"}}')
        (json_root / "meta").mkdir()
        (json_root / "meta" / "provenance.json").write_text(f'{{"doc{i}": {{"$": "{DBR}V{i}"}}}}')
    return root


@pytest.fixture
def ontology(tmp_path: Path) -> Path:
    path = tmp_path / "ontology.ttl"
    path.write_text(ONTOLOGY)
    return path


def _rows(path: Path) -> dict[str, list[str]]:
    lines = path.read_text().splitlines()
    assert lines[0] == "dataset\tentity_id\tentity_label\tentity_type"
    return {line.split("\t")[1]: line.split("\t") for line in lines[1:]}


def kg(name: str) -> str:
    return hashed_resource_uri(DBR + name)


def test_layout_matches_the_movie_preset(bundle, ontology, tmp_path):
    out = tmp_path / "out"
    prepare(bundle, ontology, out, Path("unused"), subtract=_subtract_plain)
    assert (out / "split_0/kg/seed/data.nt").read_bytes() == (bundle / "split_0/kg/seed/data.nt").read_bytes()
    for i in (1, 2, 3):
        ref = out / f"split_{i}/kg/reference"
        for rel in ("data_agg.nt", "data_agg_eval_noo.nt", "meta/verified_entities.csv", "meta/verified_entities_no_seed.csv", "data"):
            assert (ref / rel).exists(), rel
        assert (out / f"split_{i}/sources/rdf/data.nt").read_bytes() == (bundle / f"split_{i}/sources/rdf/data.nt").read_bytes()
        documents = sorted((bundle / f"split_{i}/sources/json/data").iterdir())
        assert documents
        assert [(f.name, f.read_bytes()) for f in documents] == [
            (f.name, f.read_bytes()) for f in sorted((out / f"split_{i}/sources/json/data").iterdir())]
        # The identity maps stay out of the pipeline inputs.
        assert not (out / f"split_{i}/sources/json/meta").exists()
    assert (out / "prepare.json").is_file()
    # The input bundle is not touched.
    assert not (bundle / "split_1/kg/reference/data_agg_eval_noo.nt").exists()


def test_reference_is_cumulative_and_in_the_seed_namespace(bundle, ontology, tmp_path):
    out = tmp_path / "out"
    prepare(bundle, ontology, out, Path("unused"), subtract=_subtract_plain)
    agg3 = _graph(out / "split_3/kg/reference/data_agg.nt")
    assert not any(str(t).startswith(DBR) or str(t).startswith(DBO) for triple in agg3 for t in triple)
    assert (URIRef(kg("V1")), URIRef(KG + "manufacturer"), URIRef(kg("C0"))) in agg3  # split-1 fact kept in stage 3
    seed = _graph(out / "split_0/kg/seed/data.nt")
    assert (None, SKOS.altLabel, None) in seed  # sources.py copies labels into the seed ...
    assert (None, SKOS.altLabel, None) not in agg3  # ... but they are not part of the reference
    assert {t for t in seed if t[1] != SKOS.altLabel} <= set(agg3)


def test_gold_drops_seed_facts_and_keeps_new_facts_on_seed_entities(bundle, ontology, tmp_path):
    out = tmp_path / "out"
    prepare(bundle, ontology, out, Path("unused"), subtract=_subtract_plain)
    gold = _graph(out / "split_2/kg/reference/data_agg_eval_noo.nt")
    v0, c0, made_by = URIRef(kg("V0")), URIRef(kg("C0")), URIRef(KG + "manufacturer")
    assert (v0, made_by, c0) not in gold  # seed content fact
    assert (URIRef(kg("V2")), made_by, c0) in gold  # new fact pointing to a seed entity
    assert (c0, RDFS.label, None) in gold  # its label stays, so the object can be aligned
    assert (c0, RDF.type, URIRef(KG + "Company")) in gold
    assert (None, SKOS.altLabel, None) not in gold


def test_entity_gold_without_seed(bundle, ontology, tmp_path):
    out = tmp_path / "out"
    report = prepare(bundle, ontology, out, Path("unused"), subtract=_subtract_plain)
    seed_rows = _rows(out / "split_0/kg/seed/meta/verified_entities.csv")
    assert set(seed_rows) == {kg("V0"), kg("C0")}
    assert {row[0] for row in seed_rows.values()} == {"dataset"}
    stage = {i: _rows(out / f"split_{i}/kg/reference/meta/verified_entities_no_seed.csv") for i in (1, 2, 3)}
    for i in (1, 2, 3):
        assert kg("V0") not in stage[i]  # unchanged seed entity
        assert kg("C0") in stage[i]  # returning seed entity with a changed type (MovieKG rule: kept)
        assert stage[i][kg("C0")][3] == KG + "Company"  # alphabetically first type
        assert kg("V1") in stage[i]  # only in stage 1, stays in the cumulative gold
    assert stage[3][kg("V3")][2] == "Another V three"  # code-point-first of two labels
    assert kg("Unlabeled") not in stage[3]
    split3 = report["splits"][3]
    assert split3["entities"]["subjects_without_label_excluded"] == 1
    assert split3["no_seed_entities"]["split0_entities_kept_with_changed_label_or_type"] == 1
    assert split3["no_seed_entities"]["of_which_seed_entities"] == 1


def test_inconsistent_cumulative_reference_is_rejected(bundle, ontology, tmp_path):
    agg = bundle / "split_2/kg/reference/data_agg.nt"
    agg.write_text("\n".join(agg.read_text().splitlines()[1:]) + "\n")
    with pytest.raises(PreparationError, match="union"):
        prepare(bundle, ontology, tmp_path / "out", Path("unused"), subtract=_subtract_plain)


def test_seed_from_another_mapping_is_rejected(bundle, ontology, tmp_path):
    seed = bundle / "split_0/kg/seed/data.nt"
    seed.write_text(seed.read_text().replace("http://kg.org/resource/", "http://kg.org/other/"))
    with pytest.raises(PreparationError, match="seed"):
        prepare(bundle, ontology, tmp_path / "out", Path("unused"), subtract=_subtract_plain)


def test_target_ontology_keeps_only_dbpedia_linked_terms():
    graph, report = target_ontology(Graph().parse(data=ONTOLOGY, format="turtle"))
    made_by, length = URIRef(KG + "manufacturer"), URIRef(KG + "length")
    assert graph.value(made_by, RDFS.domain) == URIRef(KG + "MeanOfTransportation")
    assert graph.value(made_by, RDFS.range) == URIRef(KG + "Organisation")
    assert graph.value(length, RDFS.domain) == URIRef(KG + "MeanOfTransportation")
    assert graph.value(length, RDFS.range) is None  # concept:number is no class: no XSD type invented
    assert graph.value(URIRef(KG + "builder"), RDFS.range) is None  # concept:Company is not declared
    assert (URIRef(KG + "buildDate"), None, None) not in graph
    assert report["properties_without_dbo_equivalent"] == ["buildDate"]
    assert report["classes_without_dbo_equivalent"] == ["Wheelbase"]
    assert report["dropped_ranges"] == {"Company": 1, "number": 1}


KGIBENCH = Path(os.environ.get("KGIBENCH_PATH", Path(__file__).resolve().parents[4] / "KGI-Bench"))


@pytest.mark.skipif(not (KGIBENCH / "uv.lock").is_file() or shutil.which("uv") is None,
                    reason="needs a KGI-Bench checkout (KGIBENCH_PATH) and uv")
def test_kgibench_subtraction_matches_the_stand_in(bundle, ontology, tmp_path):
    real, plain = tmp_path / "real", tmp_path / "plain"
    prepare(bundle, ontology, real, KGIBENCH)
    prepare(bundle, ontology, plain, Path("unused"), subtract=_subtract_plain)
    for i in (1, 2, 3):
        rel = f"split_{i}/kg/reference/data_agg_eval_noo.nt"
        assert set(_graph(real / rel)) == set(_graph(plain / rel))


def test_json_documents_with_dbpedia_iris_are_rejected(bundle, ontology, tmp_path):
    document = next((bundle / "split_2/sources/json/data").iterdir())
    document.write_text('{"label": "x", "sameAs": "http://dbpedia.org/resource/X"}')
    with pytest.raises(PreparationError, match="split_2: JSON documents contain DBpedia IRIs"):
        prepare(bundle, ontology, tmp_path / "out", Path("unused"), subtract=_subtract_plain)
