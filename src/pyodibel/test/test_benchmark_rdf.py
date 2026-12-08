import json
from pathlib import Path

from resources.text2kgbench.benchmark_rdf import (
    EntityIndex,
    Record,
    Relation,
    candidate_iri,
    literal_term,
    object_role,
    resolve_record,
    scan_dump,
    triples_of,
)


def test_candidate_iri_replaces_spaces():
    assert candidate_iri("United States") == "http://dbpedia.org/resource/United_States"
    assert candidate_iri("Alan_Bean") == "http://dbpedia.org/resource/Alan_Bean"


def test_object_role_keeps_dates_and_numbers_as_literals():
    assert object_role("1964-10-13", "Date") == "literal"
    assert object_role("−6", "number") == "literal"
    assert object_role('"Retired"', "string") == "literal"
    assert object_role("185.0 (centimetres)", "number") == "literal"
    assert object_role("Italy", "Country") == "entity"
    assert object_role("1929-06-11", "Person") == "literal"
    assert object_role("United_States_Ambassador_to_Norway", "string") == "entity"


def test_literal_terms_use_xsd():
    assert literal_term("1964-10-13").endswith("http://www.w3.org/2001/XMLSchema#date>")
    assert literal_term("−6") == '"-6"^^<http://www.w3.org/2001/XMLSchema#integer>'
    assert literal_term('"100305.0"(minutes)') == (
        '"100305.0 (minutes)"^^<http://www.w3.org/2001/XMLSchema#string>'
    )
    assert literal_term("185.0 (centimetres)").startswith('"185.0 (centimetres)"')


def test_scan_dump_keeps_exact_iris_and_english_labels(tmp_path: Path):
    dump = tmp_path / "slice.nt"
    dump.write_text(
        "\n".join(
            [
                "<http://dbpedia.org/resource/Amatriciana_sauce> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://dbpedia.org/ontology/Food> .",
                '<http://dbpedia.org/resource/Italy> <http://www.w3.org/2000/01/rdf-schema#label> "Italy"@en .',
                '<http://dbpedia.org/resource/Italien> <http://www.w3.org/2000/01/rdf-schema#label> "Italy"@de .',
                '<http://dbpedia.org/resource/Aarhus_BSS> <http://www.w3.org/2000/01/rdf-schema#label> "School of Business and Social Sciences at the Aarhus University"@en .',
                '<http://dbpedia.org/resource/Other> <http://www.w3.org/2000/01/rdf-schema#label> "School of Business and Social Sciences at the Aarhus University"@en .',
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    iris = {
        "http://dbpedia.org/resource/Amatriciana_sauce",
        "http://dbpedia.org/resource/Italy",
        "http://dbpedia.org/resource/Missing",
    }
    labels = {"Italy", "School of Business and Social Sciences at the Aarhus University"}
    index = scan_dump(dump, iris, labels, progress=False)

    assert "http://dbpedia.org/resource/Amatriciana_sauce" in index.iris
    assert "http://dbpedia.org/resource/Italy" in index.iris
    assert index.labels["Italy"] == ["http://dbpedia.org/resource/Italy"]
    assert len(index.labels["School of Business and Social Sciences at the Aarhus University"]) == 2


def test_resolve_record_maps_relation_and_falls_back_to_a_unique_label():
    relations = {
        "ont_13_food": {
            "country": Relation("country", "Country", ("http://dbpedia.org/ontology/country",)),
            "mainIngredient": Relation("mainIngredient", "Ingredient", ()),
            "ingredient": Relation("ingredient", "Food", ("http://dbpedia.org/ontology/ingredient",)),
        }
    }
    index = EntityIndex(
        iris={"http://dbpedia.org/resource/Amatriciana_sauce", "http://dbpedia.org/resource/Guanciale"},
        labels={"Italy": ["http://dbpedia.org/resource/Italy"]},
    )
    country = resolve_record(
        Record("ont_13_food_test_1", "test", "ont_13_food", "sent", "Amatriciana_sauce", "country", "Italy"),
        relations,
        index,
    )
    assert country.status == "resolved"
    assert country.subject_match == "local_name"
    assert country.object_match == "label"
    assert triples_of(country) == [
        "<http://dbpedia.org/resource/Amatriciana_sauce> "
        "<http://dbpedia.org/ontology/country> "
        "<http://dbpedia.org/resource/Italy> ."
    ]

    missing_relation = resolve_record(
        Record("id", "train", "ont_13_food", "sent", "Amatriciana_sauce", "mainIngredient", "Tomato"),
        relations,
        index,
    )
    assert missing_relation.reason == "relation_unmapped"
    assert triples_of(missing_relation) == []


def test_string_range_miss_stays_a_literal():
    relations = {
        "ont_3_airport": {
            "icaoLocationIdentifier": Relation(
                "icaoLocationIdentifier", "string", ("http://dbpedia.org/ontology/icaoLocationIdentifier",)
            )
        }
    }
    resolved = resolve_record(
        Record("id", "train", "ont_3_airport", "sent", "Some_Airport", "icaoLocationIdentifier", "EGBF"),
        relations,
        EntityIndex(iris={"http://dbpedia.org/resource/Some_Airport"}),
    )
    assert resolved.status == "resolved"
    assert resolved.object_match == "string_fallback"
    assert resolved.object_term is not None and resolved.object_term.startswith('"EGBF"')


def test_write_ontology_graphs_keeps_each_ontology_in_its_own_file(tmp_path: Path):
    from resources.text2kgbench.benchmark_rdf import write_ontology_graphs

    write_ontology_graphs(
        tmp_path,
        {
            "ont_13_food": {"<http://dbpedia.org/resource/A> <http://dbpedia.org/ontology/country> <http://dbpedia.org/resource/B> ."},
            "ont_2_musicalwork": set(),
            "ont_10_comicscharacter": {"<http://dbpedia.org/resource/C> <http://dbpedia.org/ontology/creator> <http://dbpedia.org/resource/D> ."},
        },
    )
    names = {path.name for path in tmp_path.glob("*.nt")}
    assert names == {"ont_2_musicalwork.nt", "ont_10_comicscharacter.nt", "ont_13_food.nt"}
    assert "Amatriciana" not in (tmp_path / "ont_10_comicscharacter.nt").read_text()
    assert (tmp_path / "ont_13_food.nt").read_text().startswith("<http://dbpedia.org/resource/A>")
    assert (tmp_path / "ont_2_musicalwork.nt").read_text() == ""


def test_iter_records_reads_train_and_ground_truth_as_test(tmp_path: Path):
    from resources.text2kgbench.benchmark_rdf import iter_records

    root = tmp_path / "bench"
    for split, name, sentence in (
        ("train", "ont_13_food_train.jsonl", "train sent"),
        ("ground_truth", "ont_13_food_ground_truth.jsonl", "test sent"),
    ):
        directory = root / "release" / "dbpedia_webnlg" / split
        directory.mkdir(parents=True)
        row = {
            "id": f"{split}-1",
            "sent": sentence,
            "triples": [{"sub": "Amatriciana_sauce", "rel": "country", "obj": "Italy"}],
        }
        (directory / name).write_text(json.dumps(row) + "\n", encoding="utf-8")

    records = list(iter_records(root))
    assert [record.split for record in records] == ["train", "test"]
    assert records[1].sent == "test sent"
