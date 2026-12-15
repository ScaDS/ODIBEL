#!/usr/bin/env python3
"""
Build one KGI-Bench domain variant: splits, seed, RDF source, JSON source and per-source expressible gold.

Steps, all deterministic (seed 42):
  1. ``splits.py`` (in memory): 4 overlapping subsets of the root class, one-hop reference per split.
  2. ``sources.py``: shaded seed (``kg/seed``) and RDF source (``sources/rdf``) per split.
  3. JSON source per split from the mapping (``odibel.json-mapping/v1``): one document per root
     entity, ``sources/json/data/<md5>.json``, with ``meta/provenance.json``, ``meta/verified_links.csv``
     and ``meta/verified_relation_matches.json`` as in MovieKG.
  4. Expressible gold per source, in the reference namespace: ``sources/<source>/meta/expressible.nt``.
     JSON: read back from the documents and their provenance. RDF: the source triples mapped back.
  5. ``coverage.json`` and ``coverage.md`` at the top: expressible shares, root-to-root links, overlaps.

Usage (Transport 1k, scope seeds):
    uv run resources/text2kgbench/kgi_domain.py \\
        data/text2kgbench-webnlg-dbo-rdf/kgi-bench/ont_11_meanoftransportation-en/pool.nt \\
        resources/text2kgbench/json_mappings/meanoftransportation.yaml \\
        data/kgi-bench-transport-1k-seeds --scope seeds
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from rdflib import Graph, URIRef
from rdflib.namespace import RDF, RDFS

from pyodibel.operations.rdf.json_mapping import (
    JsonMapping,
    build_documents,
    document_id,
    expressible_triples,
    root_entities,
)
from pyodibel.operations.rdf.replacer import hashed_resource_uri
from resources.text2kgbench.sources import IRI_SALTS, generate_sources, source_salt
from resources.text2kgbench.splits import generate_splits_memory

DBR = "http://dbpedia.org/resource/"
DBO = "http://dbpedia.org/ontology/"
KG_ONTOLOGY = "http://kg.org/ontology/"


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _load(path: Path) -> Graph:
    graph = Graph()
    graph.parse(path, format="nt")
    return graph


def _write_nt(path: Path, triples) -> None:
    graph = Graph()
    for triple in triples:
        graph.add(triple)
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = sorted(line for line in graph.serialize(format="nt").splitlines() if line.strip())
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _seeds(split_dir: Path) -> list[str]:
    lines = (split_dir / "index" / "entities.csv").read_text(encoding="utf-8").splitlines()[1:]
    return [line.strip().strip("<>") for line in lines if line.strip()]


def _shares(graph: Graph, stated: set) -> dict:
    content = [t for t in graph if t[1] != RDF.type]
    entities = {s for s in graph.subjects()}
    covered = {t[0] for t in stated}
    return {
        "triples": len(graph),
        "triples_without_type": len(content),
        "expressible": len(stated),
        "share": len(stated) / len(graph) if len(graph) else 0.0,
        "share_without_type": sum(1 for t in content if t in stated) / len(content) if content else 0.0,
        "subjects": len(entities),
        "subjects_with_expressible_triples": len(covered & entities),
    }


def build_json_source(split_dir: Path, reference: Graph, mapping: JsonMapping) -> dict:
    roots = _seeds(split_dir) if mapping.document_per == "seeds" else root_entities(reference, mapping.root_class)
    documents = build_documents(reference, mapping, roots)
    json_root = split_dir / "sources" / "json"
    (json_root / "data").mkdir(parents=True)
    (json_root / "meta").mkdir()
    provenance, links, stated, unmatched = {}, [], set(), []
    for root, (document, prov) in documents.items():
        doc = document_id(root)
        with open(json_root / "data" / f"{doc}.json", "w", encoding="utf-8") as handle:
            json.dump(document, handle, indent=4, sort_keys=True, ensure_ascii=False)
        provenance[doc] = prov
        links.append((f"{doc}.json", root, mapping.root_class, f"{split_dir.name}/sources/json"))
        triples, missing = expressible_triples(reference, mapping, document, prov)
        stated |= triples
        unmatched += [f"{doc}{path[1:]}" for path in missing]
    with open(json_root / "meta" / "provenance.json", "w", encoding="utf-8") as handle:
        json.dump(provenance, handle, indent=4, sort_keys=True, ensure_ascii=False)
    with open(json_root / "meta" / "verified_links.csv", "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, delimiter="\t", lineterminator="\n")
        writer.writerow(["doc_id", "entity_id", "entity_type", "dataset"])
        writer.writerows(links)
    keys = mapping.predicate_of_key()
    matches = {key: KG_ONTOLOGY + key for key, predicate in sorted(keys.items()) if predicate.startswith(DBO)}
    with open(json_root / "meta" / "verified_relation_matches.json", "w", encoding="utf-8") as handle:
        json.dump(matches, handle, indent=4)
    _write_nt(json_root / "meta" / "expressible.nt", stated)
    return {
        "documents": len(documents),
        "roots_without_document": len(set(roots) - set(documents)),
        "unmatched_paths": len(unmatched),
        **_shares(reference, stated),
    }


def rdf_expressible(split_dir: Path, split_idx: int, reference: Graph, iri_salt: str = "none") -> dict:
    """Map the shaded RDF source back to the reference namespace."""
    resource_ns = f"http://kg.org/rdf/{split_idx}/resource/"
    salt = source_salt(iri_salt, f"split_{split_idx}/sources/rdf")
    ontology_ns = f"http://kg.org/rdf/{split_idx}/ontology/"
    by_hash = {}
    for term in {*reference.subjects(), *reference.objects()}:
        if isinstance(term, URIRef) and str(term).startswith(DBR):
            by_hash[hashed_resource_uri(str(term), resource_ns, salt)] = term

    def back(term):
        if isinstance(term, URIRef):
            text = str(term)
            if text in by_hash:
                return by_hash[text]
            if text.startswith(ontology_ns):
                return URIRef(DBO + text[len(ontology_ns):])
        return term

    source = _load(split_dir / "sources" / "rdf" / "data.nt")
    mapped = {(back(s), back(p), back(o)) for s, p, o in source}
    stated = {t for t in mapped if t in reference}
    _write_nt(split_dir / "sources" / "rdf" / "meta" / "expressible.nt", stated)
    extra = _count_by_predicate(t for t in mapped if t not in reference)
    return {"source_triples": len(source), "not_in_reference_by_predicate": extra, **_shares(reference, stated)}


def _count_by_predicate(triples) -> dict[str, int]:
    counts: dict[str, int] = {}
    for _, p, _ in triples:
        key = str(p).rsplit("/", 1)[-1].rsplit("#", 1)[-1]
        counts[key] = counts.get(key, 0) + 1
    return dict(sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])))


def root_links(reference: Graph, root_class: str) -> int:
    roots = set(root_entities(reference, root_class))
    return sum(1 for s, p, o in reference if p != RDF.type and str(s) in roots and str(o) in roots)


def _markdown(report: dict) -> str:
    lines = [
        f"# Coverage: {report['name']}",
        "",
        f"Pool `{report['pool']}` (sha256 `{report['pool_sha256'][:12]}…`), root class `{report['root_class']}`, "
        f"scope `{report['scope']}`, subset size {report['subset_size']}, max hops {report['max_hops']}, "
        f"4 splits, overlap {report['overlap_ratio']}, seed {report['seed']}"
        + (f", source IRI salt `{report['iri_salt']}`." if "iri_salt" in report else "."),
        f"JSON mapping `{report['mapping']}` (sha256 `{report['mapping_sha256'][:12]}…`), documents per `{report['document_per']}`.",
        "",
        "Shares exclude `rdf:type`, which the JSON source does not write.",
        "",
        "| Split | Reference triples | Root entities | Root-to-root links | RDF expressible | JSON documents | JSON expressible | JSON subjects covered |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for row in report["splits"]:
        j, r = row["json"], row["rdf"]
        lines.append(
            f"| {row['split']} | {row['reference_triples']:,} | {row['root_entities']:,} | {row['root_to_root_links']:,} | "
            f"{r['share_without_type']:.1%} | {j['documents']:,} | {j['share_without_type']:.1%} | "
            f"{j['subjects_with_expressible_triples']:,} / {j['subjects']:,} |"
        )
    lines += ["", f"Entity overlap: {report['entity_overlap']}. Root-class overlap: {report['main_class_overlap']}.", ""]
    return "\n".join(lines)


def _span(fractions: list[float]) -> str:
    low, high = min(fractions), max(fractions)
    return f"{low:.1%}" if abs(low - high) < 1e-9 else f"{low:.1%}–{high:.1%}"


def build(
    pool: Path, mapping_path: Path, output: Path, *, scope: str, subset_size: int, max_hops: int,
    seed: int = 42, iri_salt: str = "none",
) -> dict:
    if output.exists():
        raise SystemExit(f"output exists: {output}")
    mapping = JsonMapping.load(mapping_path)
    stats = generate_splits_memory(
        str(pool), str(output), mapping.root_class,
        subset_size=subset_size, max_hops=max_hops, main_class_scope=scope, seed=seed,
    )
    generate_sources(str(output), iri_salt=iri_salt)
    report = {
        "name": output.name,
        "pool": pool.name,
        "pool_sha256": _sha256(pool),
        "mapping": mapping_path.name,
        "mapping_sha256": _sha256(mapping_path),
        "root_class": mapping.root_class,
        "document_per": mapping.document_per,
        "scope": scope,
        "subset_size": subset_size,
        "max_hops": max_hops,
        "overlap_ratio": 0.04,
        "seed": seed,
        **({"iri_salt": iri_salt} if iri_salt != "none" else {}),
        "entity_overlap": _span([max(v["pct_left"], v["pct_right"]) for v in stats["subgraph_overlaps"].values()]),
        "main_class_overlap": _span([max(v["pct_left"], v["pct_right"]) for v in stats["subgraph_main_class_overlaps"].values()]),
        "splits": [],
    }
    for split_dir in sorted(output.glob("split_*"), key=lambda p: int(p.name.split("_")[1])):
        idx = int(split_dir.name.split("_")[1])
        reference = _load(split_dir / "kg" / "reference" / "data.nt")
        print(f"{split_dir.name}: JSON and expressible gold", file=sys.stderr)
        report["splits"].append({
            "split": idx,
            "reference_triples": len(reference),
            "root_entities": len(root_entities(reference, mapping.root_class)),
            "root_to_root_links": root_links(reference, mapping.root_class),
            "json": build_json_source(split_dir, reference, mapping),
            "rdf": rdf_expressible(split_dir, idx, reference, iri_salt),
        })
    (output / "coverage.json").write_text(json.dumps(report, indent=1) + "\n", encoding="utf-8")
    (output / "coverage.md").write_text(_markdown(report), encoding="utf-8")
    return report


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1], formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("pool", type=Path, help="English-label pool of the domain (pool.nt)")
    parser.add_argument("mapping", type=Path, help="JSON mapping (odibel.json-mapping/v1)")
    parser.add_argument("output", type=Path, help="Output directory (must not exist)")
    parser.add_argument("--scope", choices=("seeds", "reachable"), required=True)
    parser.add_argument("--subset-size", type=int, default=250)
    parser.add_argument("--max-hops", type=int, default=1)
    parser.add_argument("--iri-salt", choices=IRI_SALTS, default="none",
                        help="Shading of source IRIs, see sources.py. The release default is none.")
    args = parser.parse_args(argv)
    report = build(args.pool, args.mapping, args.output, scope=args.scope, subset_size=args.subset_size,
                   max_hops=args.max_hops, iri_salt=args.iri_salt)
    print(_markdown(report))


if __name__ == "__main__":
    main()
