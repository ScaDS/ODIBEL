"""JSON sources from a per-predicate mapping: depth limit, root-class rule, expressible gold (#29)."""

from __future__ import annotations

from pathlib import Path

import pytest
from rdflib import Graph, Literal, Namespace, URIRef
from rdflib.namespace import RDF, RDFS, XSD

from pyodibel.operations.rdf.construct import DirectMappingType
from pyodibel.operations.rdf.json_export import build_recursive_json
from pyodibel.operations.rdf.json_mapping import (
    JsonMapping,
    build_documents,
    document_id,
    expressible_triples,
)

DBO = Namespace("http://dbpedia.org/ontology/")
DBR = Namespace("http://dbpedia.org/resource/")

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
  isPartOf: {mode: nest}
  length: {mode: value}
  headquarter: {mode: label}
"""


@pytest.fixture
def graph() -> Graph:
    g = Graph()
    car, next_car, ford, usa, dearborn = DBR.Car_A, DBR.Car_B, DBR.Ford, DBR.United_States, DBR.Dearborn
    for vehicle in (car, next_car):
        g.add((vehicle, RDF.type, DBO.MeanOfTransportation))
    g.add((car, RDFS.label, Literal("Car A", lang="en")))
    g.add((next_car, RDFS.label, Literal("Car B", lang="en")))
    g.add((car, DBO.manufacturer, ford))
    g.add((car, DBO.successor, next_car))
    g.add((car, DBO.isPartOf, next_car))  # nest predicate, but the object is a vehicle
    g.add((car, DBO.length, Literal("4.8E3", datatype=XSD.double)))
    g.add((car, DBO.length, Literal("4800", datatype=URIRef("http://dbpedia.org/datatype/Length"))))
    g.add((ford, RDFS.label, Literal("Ford", lang="en")))
    g.add((ford, DBO.country, usa))
    g.add((ford, DBO.headquarter, dearborn))
    g.add((usa, RDFS.label, Literal("United States", lang="en")))
    g.add((usa, DBO.country, usa))
    g.add((dearborn, RDFS.label, Literal("Dearborn", lang="en")))
    return g


@pytest.fixture
def mapping(tmp_path: Path) -> JsonMapping:
    path = tmp_path / "mapping.yaml"
    path.write_text(MAPPING)
    return JsonMapping.load(path)


def test_without_new_arguments_nesting_is_unlimited(graph):
    mappings = {str(DBO.manufacturer): DirectMappingType.OBJECT, str(DBO.country): DirectMappingType.OBJECT,
                str(RDFS.label): DirectMappingType.LITERAL}
    document, _ = build_recursive_json(DBR.Car_A, graph, mappings=mappings, trace=True)
    # the United States' own country is itself: already visited, so written as a label
    assert document["manufacturer"]["country"] == {"label": "United States", "country": "United States"}


def test_depth_limit_writes_deeper_entities_as_labels(graph, mapping):
    document, provenance = build_documents(graph, mapping, [str(DBR.Car_A)])[str(DBR.Car_A)]
    assert document["manufacturer"] == {"label": "Ford", "country": "United States", "headquarter": "Dearborn"}
    assert provenance["$.manufacturer"] == str(DBR.Ford)
    assert provenance["$.manufacturer.country"] == str(DBR.United_States)


def test_root_class_objects_are_labels_whatever_the_mode(graph, mapping):
    document, provenance = build_documents(graph, mapping, [str(DBR.Car_A)])[str(DBR.Car_A)]
    assert document["successor"] == "Car B"
    assert document["isPartOf"] == "Car B"
    assert provenance["$.isPartOf"] == str(DBR.Car_B)


def test_type_is_not_written_and_literals_keep_their_lexical_form(graph, mapping):
    document, _ = build_documents(graph, mapping, [str(DBR.Car_A)])[str(DBR.Car_A)]
    assert "type" not in document
    # rdflib normalizes the lexical form of known datatypes: 4.8E3 (xsd:double) becomes 4800.0
    assert sorted(document["length"]) == ["4800", "4800.0"]


def test_expressible_triples_are_the_reference_triples_a_document_states(graph, mapping):
    document, provenance = build_documents(graph, mapping, [str(DBR.Car_A)])[str(DBR.Car_A)]
    stated, unmatched = expressible_triples(graph, mapping, document, provenance)
    assert unmatched == []
    assert all(t in graph for t in stated)
    not_stated = {t for t in graph if t not in stated}
    assert not_stated == {
        (DBR.Car_A, RDF.type, DBO.MeanOfTransportation),
        (DBR.Car_B, RDF.type, DBO.MeanOfTransportation),
        # the country's own country is two levels down
        (DBR.United_States, DBO.country, DBR.United_States),
    }


def test_document_id_is_md5_of_the_iri():
    assert document_id("http://dbpedia.org/resource/Car_A") == "a21d19b4be5d7b33e5ad301c7c955d43"


def test_unknown_mode_is_rejected(tmp_path: Path):
    path = tmp_path / "bad.yaml"
    path.write_text(MAPPING.replace("{mode: value}", "{mode: inline}"))
    with pytest.raises(ValueError, match="unknown mode"):
        JsonMapping.load(path)
