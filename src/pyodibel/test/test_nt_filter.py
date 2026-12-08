"""Streaming property filter and class-reachable subgraph."""

from __future__ import annotations

import bz2
from pathlib import Path

import pytest

from pyodibel.operations.rdf.nt_filter import (
    english_label_filter_nt,
    property_filter_nt,
    reachable_subgraph_nt,
)
from pyodibel.operations.rdf.nt_io import load_nt

RDF_TYPE = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"
LABEL = "<http://www.w3.org/2000/01/rdf-schema#label>"
FOOD = "<http://example.org/Food>"
CITY = "<http://example.org/City>"
COUNTRY = "<http://example.org/Country>"
REGION = "<http://example.org/region>"
IS_PART_OF = "<http://example.org/isPartOf>"
OTHER = "<http://example.org/other>"


def _graph() -> str:
    return "\n".join(
        [
            f"<food1> {RDF_TYPE} {FOOD} .",
            f"<city1> {RDF_TYPE} {CITY} .",
            f"<country1> {RDF_TYPE} {COUNTRY} .",
            f"<city2> {RDF_TYPE} {CITY} .",
            f"<food1> {REGION} <city1> .",
            f"<city1> {IS_PART_OF} <country1> .",
            f"<city2> {IS_PART_OF} <country1> .",
            f'<food1> {LABEL} "Pizza"@en .',
            f"<food1> {OTHER} <city2> .",
            f"<food1> {RDF_TYPE} <http://example.org/Dish> .",
            "",
        ]
    )


def _lines(path: Path) -> list[str]:
    return [line for line in path.read_text(encoding="utf-8").splitlines() if line]


def test_property_filter_keeps_listed_predicates(tmp_path: Path):
    source = tmp_path / "dump.nt"
    source.write_text(_graph(), encoding="utf-8")
    output = tmp_path / "filtered.nt"

    stats = property_filter_nt(source, output, [REGION, LABEL])

    assert stats["triples"] == 2
    predicates = {line.split()[1] for line in _lines(output)}
    assert predicates == {REGION, LABEL}
    assert '"Pizza"@en' in output.read_text(encoding="utf-8")


def test_property_filter_reads_bz2(tmp_path: Path):
    source = tmp_path / "dump.nt.bz2"
    source.write_bytes(bz2.compress(_graph().encode("utf-8")))
    output = tmp_path / "filtered.nt"

    stats = property_filter_nt(source, output, [REGION])

    assert stats["triples"] == 1
    assert load_nt(output)[0][1] == REGION


def test_property_filter_refuses_existing_output(tmp_path: Path):
    source = tmp_path / "dump.nt"
    source.write_text(_graph(), encoding="utf-8")
    output = tmp_path / "filtered.nt"
    output.write_text("", encoding="utf-8")

    with pytest.raises(ValueError, match="already exists"):
        property_filter_nt(source, output, [REGION])


def test_reachable_subgraph_follows_relations_from_root(tmp_path: Path):
    source = tmp_path / "dump.nt"
    source.write_text(_graph(), encoding="utf-8")
    output = tmp_path / "reachable.nt"

    stats = reachable_subgraph_nt(
        source,
        output,
        classes=[FOOD, CITY, COUNTRY],
        properties=[REGION, IS_PART_OF],
        root_class=FOOD,
    )

    assert stats == {
        "class_entities": 4,
        "seeds": 1,
        "edges": 3,
        "reachable_entities": 3,
        "triples": 6,
    }
    text = output.read_text(encoding="utf-8")
    assert "<city2>" not in text
    assert "<http://example.org/Dish>" not in text
    assert '"Pizza"@en' in text
    assert f"<food1> {REGION} <city1>" in text
    assert f"<city1> {IS_PART_OF} <country1>" in text


def test_reachable_subgraph_respects_max_hops(tmp_path: Path):
    source = tmp_path / "dump.nt"
    source.write_text(_graph(), encoding="utf-8")
    output = tmp_path / "reachable.nt"

    stats = reachable_subgraph_nt(
        source,
        output,
        classes=["<http://example.org/Food>", CITY, COUNTRY],
        properties=[REGION, IS_PART_OF],
        root_class="<http://example.org/Food>",
        max_hops=1,
    )

    assert stats["reachable_entities"] == 2
    assert "<country1>" not in output.read_text(encoding="utf-8")


def test_english_label_filter_keeps_en_and_other_predicates(tmp_path: Path):
    source = tmp_path / "dump.nt"
    source.write_text(
        "\n".join(
            [
                '<food1> <http://www.w3.org/2000/01/rdf-schema#label> "Pizza"@en .',
                '<food1> <http://www.w3.org/2000/01/rdf-schema#label> "Pizza"@en-GB .',
                '<food1> <http://www.w3.org/2000/01/rdf-schema#label> "Pizza"@fr .',
                '<food1> <http://www.w3.org/2000/01/rdf-schema#label> "Pizza" .',
                f"<food1> {RDF_TYPE} {FOOD} .",
                "",
            ]
        ),
        encoding="utf-8",
    )
    output = tmp_path / "en.nt"

    stats = english_label_filter_nt(source, output)

    assert stats == {"triples_seen": 5, "triples": 3, "labels_kept": 2, "labels_dropped": 2}
    text = output.read_text(encoding="utf-8")
    assert "@fr" not in text
    assert '"Pizza" .' not in text
    assert "@en " in text
    assert "@en-GB" in text
    assert RDF_TYPE in text


def test_reachable_subgraph_requires_root_class(tmp_path: Path):
    source = tmp_path / "dump.nt"
    source.write_text(_graph(), encoding="utf-8")

    with pytest.raises(ValueError, match="not in classes"):
        reachable_subgraph_nt(
            source,
            tmp_path / "out.nt",
            classes=[CITY],
            properties=[REGION],
            root_class=FOOD,
        )
