"""Compare a MovieKG text rebuild with the published Zenodo 1.2.0 bundle.

Rebuilds split indexes and text sources from ``data/moviekg-generation-inputs``.
Reference, seed, RDF and JSON are not rebuilt. For the small bundle (``film_100``)
the published graphs are compared as triple sets, including the RDF source after
its per-split namespace is rewritten to the seed namespace.

The published tree is only read. A mismatch in rebuilt indexes or text bytes
exits with status 1. Graph differences are reported and do not by themselves
fail the run: those graphs were not regenerated.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter
from pathlib import Path

from rdflib import RDF, URIRef, Graph

import generate

_RDF_RESOURCE = re.compile(r"^http://kg.org/rdf/\d+/resource/")
_RDF_ONTOLOGY = re.compile(r"^http://kg.org/rdf/\d+/ontology/")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def read_uris(path: Path) -> list[str]:
    uris: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        text = line.strip()
        if text and text != "entity_id":
            uris.append(text)
    return uris


def blank_lines(path: Path) -> int:
    return sum(1 for line in path.read_text(encoding="utf-8").splitlines() if not line.strip())


def size_name(select: str) -> str:
    return Path(generate.SIZES[select]["selection"]).stem


def _norm(term):
    if isinstance(term, URIRef):
        rewritten = _RDF_ONTOLOGY.sub("http://kg.org/ontology/", _RDF_RESOURCE.sub("http://kg.org/resource/", str(term)))
        if rewritten != str(term):
            return URIRef(rewritten)
    return term


def triple_set(path: Path) -> set[tuple]:
    graph = Graph()
    graph.parse(path.as_posix(), format="nt")
    return {(_norm(s), _norm(p), _norm(o)) for s, p, o in graph}


def _local(term) -> str:
    return str(term).rsplit("/", 1)[-1]


def _dir_digest(directory: Path) -> dict[str, str]:
    return {path.name: sha256_file(path) for path in sorted(directory.glob("*.nt"))}


def text_compare(subsets: list[list[str]], published: Path) -> list[dict]:
    rows = []
    for idx, subset in enumerate(subsets):
        published_text = published / f"split_{idx}" / "sources" / "text" / "data"
        missing: list[str] = []
        mismatches = 0
        copied = 0
        for uri in subset:
            name = generate.hash_uri(uri) + ".txt"
            src = generate.ACQ_DIR / "text" / name
            dst = published_text / name
            if not src.exists() or src.stat().st_size == 0:
                missing.append(uri)
                continue
            copied += 1
            if not dst.exists() or src.read_bytes() != dst.read_bytes():
                mismatches += 1
        published_names = {path.name for path in published_text.glob("*.txt")}
        expected_names = {generate.hash_uri(uri) + ".txt" for uri in subset if uri not in missing}
        rows.append(
            {
                "split": idx,
                "entities": len(subset),
                "text": copied,
                "missing": missing,
                "text_byte_mismatches": mismatches,
                "text_names_equal": published_names == expected_names,
            }
        )
    return rows


def selection_report(select: str, published_root: Path) -> dict:
    generate.apply_select(select)
    name = size_name(select)
    published = published_root / name
    selection = read_uris(generate.ENTITY_LIST_PATH)
    master_path = published / "entities" / "master_entities.csv"
    master = read_uris(master_path)
    subsets = generate.build_exact_subsets(
        selection, generate.NUM_SUBSETS, generate.OVERLAP_RATIO, generate.SUBSET_SIZE
    )
    splits = []
    for idx, subset in enumerate(subsets):
        index = read_uris(published / f"split_{idx}" / "index" / "entities.csv")
        splits.append(
            {
                "split": idx,
                "entities": len(index),
                "index_equal": set(index) == set(subset),
                "blank_lines": blank_lines(published / f"split_{idx}" / "index" / "entities.csv"),
            }
        )
    text = text_compare(subsets, published)
    for split, row in zip(splits, text):
        split.update(row)
    return {
        "select": select,
        "bundle": name,
        "selection_n": len(selection),
        "master_n": len(master),
        "master_set_equal": set(master) == set(selection),
        "master_order_equal": master == selection,
        "master_blank_lines": blank_lines(master_path),
        "pairwise_film_overlap": sorted(
            len(set(subsets[i]) & set(subsets[j]))
            for i in range(len(subsets))
            for j in range(i + 1, len(subsets))
        ),
        "splits": splits,
    }


def _count_terms(triples: set[tuple]) -> dict:
    predicates = Counter(str(p) for _, p, _ in triples)
    types = Counter(str(o) for _, p, o in triples if p == RDF.type)
    return {
        "triples": len(triples),
        "subjects": len({s for s, _, _ in triples}),
        "predicates": dict(predicates.most_common()),
        "types": dict(types.most_common()),
    }


def graph_report(published: Path, selection: list[str]) -> dict:
    """Semantic comparison of the published film_100 graphs. Read-only."""
    subsets = generate.build_exact_subsets(
        selection, generate.NUM_SUBSETS, generate.OVERLAP_RATIO, generate.SUBSET_SIZE
    )
    references: list[set[tuple]] = []
    splits = []
    for idx, subset in enumerate(subsets):
        root = published / f"split_{idx}"
        seed = triple_set(root / "kg" / "seed" / "data.nt")
        reference = triple_set(root / "kg" / "reference" / "data.nt")
        rdf = triple_set(root / "sources" / "rdf" / "data.nt")
        agg = triple_set(root / "kg" / "reference" / "data_agg.nt")
        references.append(reference)
        union: set[tuple] = set()
        for earlier in references:
            union |= earlier
        film_hashes = {generate.hash_uri(uri) for uri in subset}
        seed_locals = {_local(s) for s, _, _ in seed}
        rdf_locals = {_local(s) for s, _, _ in rdf}
        seed_dir = root / "kg" / "seed" / "data"
        reference_dir = root / "kg" / "reference" / "data"
        seed_files = _dir_digest(seed_dir)
        reference_files = _dir_digest(reference_dir)
        byte_differ = [
            name for name in seed_files if name in reference_files and seed_files[name] != reference_files[name]
        ]
        byte_differ_same_triples = sum(
            1
            for name in byte_differ
            if triple_set(seed_dir / name) == triple_set(reference_dir / name)
        )
        json_names = {path.name for path in (root / "sources" / "json" / "data").glob("*.json")}
        expected_json = {generate.hash_uri(uri) + ".json" for uri in subset}
        splits.append(
            {
                "split": idx,
                "seed": _count_terms(seed),
                "seed_equals_reference": seed == reference,
                "seed_bytes_equal_reference": sha256_file(root / "kg" / "seed" / "data.nt")
                == sha256_file(root / "kg" / "reference" / "data.nt"),
                "rdf_equals_seed": rdf == seed,
                "rdf_only": len(rdf - seed),
                "seed_only": len(seed - rdf),
                "seed_only_predicates": dict(Counter(str(p) for _, p, _ in seed - rdf)),
                "seed_lines_equal_reference": set((root / "kg" / "seed" / "data.nt").read_bytes().splitlines())
                == set((root / "kg" / "reference" / "data.nt").read_bytes().splitlines()),
                "films_in_seed": len(film_hashes & seed_locals),
                "films_in_rdf": len(film_hashes & rdf_locals),
                "shared_local_names_seed_rdf": len(seed_locals & rdf_locals),
                "seed_subjects": len(seed_locals),
                "data_agg_triples": len(agg),
                "data_agg_equals_reference_union": agg == union,
                "per_entity_files_equal": seed_files == reference_files,
                "per_entity_files": len(seed_files),
                "per_entity_byte_differences": len(byte_differ),
                "per_entity_byte_differences_same_triples": byte_differ_same_triples,
                "json_names_are_index_md5": json_names <= expected_json,
                "json_files": len(json_names),
                "json_missing": len(expected_json - json_names),
            }
        )
    subject_sets = [
        {_local(s) for s, _, _ in triple_set(published / f"split_{idx}" / "kg" / "seed" / "data.nt")}
        for idx in range(len(subsets))
    ]
    overlap = {}
    for i in range(len(subject_sets)):
        for j in range(i + 1, len(subject_sets)):
            inter = subject_sets[i] & subject_sets[j]
            smaller = min(len(subject_sets[i]), len(subject_sets[j]))
            overlap[f"split_{i}-split_{j}"] = {
                "count": len(inter),
                "pct_of_smaller": round(len(inter) / smaller, 4) if smaller else 0.0,
            }
    return {"bundle": published.name, "splits": splits, "subject_overlap": overlap}


def ontology_report(published_root: Path, inputs: Path) -> dict:
    kgpipe = sha256_file(inputs / "ontology" / "movie-ontology.ttl")
    zenodo_backup = sha256_file(inputs / "ontology" / "movie-ontology-zenodo.ttl")
    bundles = {}
    for name in ("film_100", "film_1k", "film_10k"):
        digest = sha256_file(published_root / name / "ontology.ttl")
        bundles[name] = {
            "sha256": digest,
            "matches_kgpipe_ontology": digest == kgpipe,
            "matches_older_backup": digest == zenodo_backup,
        }
    return {
        "kgpipe_sha256": kgpipe,
        "older_backup_sha256": zenodo_backup,
        "bundles": bundles,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--published",
        type=Path,
        default=Path("data/moviekg-v1.2.0"),
        help="Local Zenodo 1.2.0 extract. Not a registered dataset.",
    )
    parser.add_argument("--select", choices=tuple(generate.SIZES), default="small")
    parser.add_argument("--output", type=Path, required=True, help="Directory for the rebuilt text bundle.")
    parser.add_argument("--stats", type=Path, default=None, help="Write the machine-readable report here.")
    args = parser.parse_args()

    published_bundle = args.published / size_name(args.select)
    reproduction = generate.reproduce_text_bundle(args.output, args.select, published_bundle)
    selections = {select: selection_report(select, args.published) for select in generate.SIZES}
    generate.apply_select(args.select)
    graphs = graph_report(published_bundle, read_uris(generate.ENTITY_LIST_PATH))
    report = {
        "reproduction": reproduction,
        "selections": selections,
        "graphs": graphs,
        "ontology": ontology_report(args.published, generate.INPUTS),
    }
    text = json.dumps(report, indent=2)
    if args.stats is not None:
        args.stats.parent.mkdir(parents=True, exist_ok=True)
        args.stats.write_text(text + "\n", encoding="utf-8")
    print(text)

    failed = False
    for select, row in selections.items():
        indexes_ok = row["master_set_equal"] and all(split["index_equal"] for split in row["splits"])
        text_ok = all(split["text_names_equal"] and split["text_byte_mismatches"] == 0 for split in row["splits"])
        print(f"{select}: indexes={indexes_ok} text={text_ok}")
        failed = failed or not indexes_ok or not text_ok
    for split in graphs["splits"]:
        print(
            f"film_100 split_{split['split']}: "
            f"seed==reference {split['seed_equals_reference']}, "
            f"rdf==seed {split['rdf_equals_seed']} "
            f"(rdf_only={split['rdf_only']}, seed_only={split['seed_only']}), "
            f"films in seed {split['films_in_seed']}"
        )
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
