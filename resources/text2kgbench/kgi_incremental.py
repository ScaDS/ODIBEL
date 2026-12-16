#!/usr/bin/env python3
"""
Prepare a KGI-Bench domain variant for incremental RDF integration and evaluation (#29).

``kgi_domain.py`` writes the reference in DBpedia IRIs and per-split, three-column entity files.
The KGI-Bench movie preset (``kgibench evaluate --benchmark movie``) expects the MovieKG layout:
a cumulative, seed-free reference and four-column entity gold in the target namespace. This step
reads a built bundle without changing it and writes a separate build:

  ontology.ttl                                    Text2KGBench ontology resolved to http://kg.org/ontology/
  split_0/kg/seed/data.nt                         copy of the built split-0 seed
  split_0/kg/seed/meta/verified_entities.csv      seed entities, four columns
  split_i/sources/rdf/data.nt                     copy of the built RDF source (i >= 1)
  split_i/sources/json/data/*.json                copy of the built JSON documents (i >= 1); their
                                                  meta/ (DBpedia identity maps) is evaluation-only and not copied
  split_i/kg/reference/data_agg.nt                cumulative reference of splits 0..i, in the seed's namespace
  split_i/kg/reference/meta/verified_entities.csv entities of that graph, four columns
  split_i/kg/reference/data_agg_eval_noo.nt       data_agg.nt minus the split-0 seed, labels and types kept
  split_i/kg/reference/meta/verified_entities_no_seed.csv
  prepare.json                                    checks, counts and exclusions

Shading is ``shade_reference_graph`` with the namespaces ``sources.py`` uses for the seed, so the
reference and the seed share one namespace (asserted: shading reference split 0 gives the seed).
The reference is shaded without ``copy_labels``: the ``skos:altLabel`` copy of every label that
``sources.py`` adds to seed and sources is not part of the reference (MovieKG has none either),
and no integration result could be scored on it.
The seed subtraction is KGI-Bench's own ``kgibench prepare subtract --keep-labels --keep-types``
(the MovieKG 1.2.0 recipe), run from the KGI-Bench checkout given with ``--kgibench``.
The entity gold without the seed is ``pyodibel data no-seed-entities`` (whole-row difference
against split 0). Entity rows use the MovieKG conventions: ``dataset`` as the provenance value of
every row, one row per labeled subject, the code-point-first label, the alphabetically first type
(``owl:Thing`` when untyped).

Usage:
    uv run resources/text2kgbench/kgi_incremental.py \\
        data/kgi-bench-transport-1k-seeds \\
        data/text2kgbench-v1-dbo/ontologies/11_meanoftransportation_ontology.ttl \\
        data/kgi-bench-transport-1k-seeds-incremental --kgibench ../KGI-Bench
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from collections import Counter
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from rdflib import OWL, RDF, RDFS, SKOS, Graph, Literal, URIRef

from pyodibel.datasets.mp_mf.eval_gold import NO_SEED_ENTITIES, VERIFIED_ENTITIES, write_no_seed_entities
from pyodibel.operations.rdf.replacer import shade_reference_graph

DBO = "http://dbpedia.org/ontology/"
DBR = "http://dbpedia.org/resource/"
KG_ONTOLOGY = "http://kg.org/ontology/"
KG_RESOURCE = "http://kg.org/resource/"
DATASET = "dataset"  # provenance value of every entity row, as in MovieKG 1.2.0
HEADER = "dataset\tentity_id\tentity_label\tentity_type"
# The KGpipe dataset loader requires a data/ directory in every graph bundle; left empty here.
LOADER_BUNDLES = ("kg/seed", "kg/reference", "sources/rdf")


class PreparationError(RuntimeError):
    """A consistency check failed; nothing in the output should be used."""


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _load(path: Path) -> Graph:
    graph = Graph()
    graph.parse(path, format="nt")
    return graph


def _write_nt(path: Path, graph: Graph) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = sorted(line for line in graph.serialize(format="nt").splitlines() if line.strip())
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _shade(graph: Graph) -> Graph:
    return shade_reference_graph(graph, resource_namespace=KG_RESOURCE, ontology_target_ns=KG_ONTOLOGY, copy_labels=False)


def _local(uri) -> str:
    return str(uri).rsplit("#", 1)[-1].rsplit("/", 1)[-1]


# ---------------------------------------------------------------- ontology


def target_ontology(source: Graph) -> tuple[Graph, dict]:
    """Resolve the aligned Text2KGBench ontology to the target vocabulary of the seed.

    A class or property is kept only if it has an ``owl:equivalentClass`` / ``owl:equivalentProperty``
    in the DBpedia ontology; ``dbo:X`` becomes ``kg:X``, as in the shaded seed. A domain or range is
    kept only if it names such a class. Nothing is added: literal ranges (``concept:number``,
    ``concept:Date``, ...) are not DBpedia classes and are dropped, not guessed as XSD types.
    """
    out = Graph()
    out.bind("kg", KG_ONTOLOGY)
    out.bind("dbo", DBO)
    out.bind("owl", OWL)
    ontology = URIRef(KG_ONTOLOGY)
    out.add((ontology, RDF.type, OWL.Ontology))
    for iri in sorted(source.subjects(RDF.type, OWL.Ontology)):
        out.add((ontology, RDFS.seeAlso, iri))

    classes: dict = {}
    unlinked_classes = []
    for cls in sorted(set(source.subjects(RDF.type, OWL.Class))):
        targets = sorted(str(o) for o in source.objects(cls, OWL.equivalentClass) if str(o).startswith(DBO))
        if not targets:
            unlinked_classes.append(_local(cls))
            continue
        target = URIRef(KG_ONTOLOGY + targets[0][len(DBO):])
        classes[cls] = target
        out.add((target, RDF.type, OWL.Class))
        out.add((target, OWL.equivalentClass, URIRef(targets[0])))
        label = source.value(cls, RDFS.label)
        out.add((target, RDFS.label, Literal(str(label) if label else _local(target))))

    kept, unlinked_props = [], []
    dropped = {"domain": Counter(), "range": Counter()}
    for kind in (OWL.ObjectProperty, OWL.DatatypeProperty):
        for prop in sorted(set(source.subjects(RDF.type, kind))):
            targets = sorted(str(o) for o in source.objects(prop, OWL.equivalentProperty) if str(o).startswith(DBO))
            if not targets:
                unlinked_props.append(_local(prop))
                continue
            target = URIRef(KG_ONTOLOGY + targets[0][len(DBO):])
            out.add((target, RDF.type, kind))
            out.add((target, OWL.equivalentProperty, URIRef(targets[0])))
            label = source.value(prop, RDFS.label)
            out.add((target, RDFS.label, Literal(str(label) if label else _local(target))))
            row = {"property": _local(target), "declared_as": _local(kind)}
            for axis, predicate in (("domain", RDFS.domain), ("range", RDFS.range)):
                value = source.value(prop, predicate)
                if value is not None and value in classes:
                    out.add((target, predicate, classes[value]))
                    row[axis] = _local(classes[value])
                else:
                    row[axis] = None
                    if value is not None:
                        dropped[axis][_local(value)] += 1
            kept.append(row)

    report = {
        "classes": len(classes),
        "classes_without_dbo_equivalent": sorted(unlinked_classes),
        "properties": len(kept),
        "properties_without_dbo_equivalent": sorted(unlinked_props),
        "properties_with_domain": sum(1 for r in kept if r["domain"]),
        "properties_with_range": sum(1 for r in kept if r["range"]),
        "dropped_domains": dict(sorted(dropped["domain"].items())),
        "dropped_ranges": dict(sorted(dropped["range"].items())),
        "declarations": sorted(kept, key=lambda r: r["property"]),
    }
    return out, report


def ontology_coverage(ontology: Graph, seed: Graph) -> dict:
    """Which seed predicates and types the target ontology declares (lookup is by exact IRI)."""
    props = {str(p): p for kind in (OWL.ObjectProperty, OWL.DatatypeProperty) for p in ontology.subjects(RDF.type, kind)}
    classes = {str(c) for c in ontology.subjects(RDF.type, OWL.Class)}
    used = Counter(str(p) for _, p, _ in seed if str(p).startswith(KG_ONTOLOGY))
    types = Counter(str(o) for o in seed.objects(None, RDF.type))
    declared = {p: n for p, n in used.items() if p in props}
    with_domain = {p: n for p, n in declared.items() if ontology.value(props[p], RDFS.domain) is not None}
    with_range = {p: n for p, n in declared.items() if ontology.value(props[p], RDFS.range) is not None}
    return {
        "seed_predicates": len(used),
        "seed_predicates_declared": len(declared),
        "seed_triples_with_declared_predicate": f"{sum(declared.values())} / {sum(used.values())}",
        "seed_triples_with_domain": f"{sum(with_domain.values())} / {sum(used.values())}",
        "seed_triples_with_range": f"{sum(with_range.values())} / {sum(used.values())}",
        "seed_predicates_undeclared": sorted(_local(p) for p in used if p not in props),
        "seed_types": {_local(t): n for t, n in sorted(types.items())},
        "seed_types_undeclared": sorted(_local(t) for t in types if t not in classes),
    }


# ---------------------------------------------------------------- entities


def entity_rows(graph: Graph) -> tuple[list[str], dict]:
    labels: dict[str, set[str]] = {}
    types: dict[str, set[str]] = {}
    for s, _, o in graph.triples((None, RDFS.label, None)):
        labels.setdefault(str(s), set()).add(str(o))
    for s, _, o in graph.triples((None, RDF.type, None)):
        types.setdefault(str(s), set()).add(str(o))
    subjects = {str(s) for s in graph.subjects() if isinstance(s, URIRef)}
    rows = []
    for entity in sorted(labels):
        label = min(labels[entity])
        if any(c in label for c in "\t\r\n"):
            raise PreparationError(f"label of {entity} contains a tab or line break")
        rows.append("\t".join([DATASET, entity, label, min(types.get(entity, {str(OWL.Thing)}))]))
    stats = {
        "rows": len(rows),
        "subjects": len(subjects),
        "subjects_without_label_excluded": len(subjects - set(labels)),
        "entities_with_several_labels": sum(1 for v in labels.values() if len(v) > 1),
        "entities_with_several_types": sum(1 for e in labels if len(types.get(e, ())) > 1),
        "entities_without_type": sum(1 for e in labels if e not in types),
    }
    return rows, stats


def _write_rows(path: Path, rows: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([HEADER, *rows]) + "\n", encoding="utf-8")


# ---------------------------------------------------------------- checks


def _iris(graph: Graph, prefix: str) -> set[str]:
    return {str(t) for t in graph.all_nodes() if isinstance(t, URIRef) and str(t).startswith(prefix)} | {
        str(p) for p in graph.predicates() if str(p).startswith(prefix)
    }


def check(condition: bool, message: str) -> None:
    if not condition:
        raise PreparationError(message)


def kgibench_subtract(kgibench: Path, graph: Path, seed: Path, output: Path) -> None:
    env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"}
    # kgibench imports kgpipe, which connects to its configured system graph (provenance store) at
    # import time. The subtraction does not use it, so it must not depend on that service.
    env["KGPIPE_SYS_KG_URL"] = "memory://"
    argv = ["uv", "run", "--project", str(kgibench), "--frozen", "kgibench", "prepare", "subtract",
            str(graph.resolve()), str(seed.resolve()), "-o", str(output.resolve()), "--keep-labels", "--keep-types"]
    proc = subprocess.run(argv, cwd=kgibench, env=env, capture_output=True, text=True)
    if proc.returncode != 0 or not output.is_file():
        raise PreparationError(f"kgibench prepare subtract failed ({proc.returncode}): {proc.stderr[-800:]}")


def _git(repo: Path, *args: str) -> str | None:
    try:
        return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


# ---------------------------------------------------------------- build


def prepare(bundle: Path, ontology_path: Path, output: Path, kgibench: Path, subtract=kgibench_subtract) -> dict:
    if output.exists():
        raise SystemExit(f"output exists: {output}")
    splits = sorted(int(p.name.split("_")[1]) for p in bundle.glob("split_*") if p.is_dir())
    check(splits == list(range(len(splits))) and len(splits) >= 2, f"unexpected splits in {bundle}: {splits}")
    output.mkdir(parents=True)

    references = [_load(bundle / f"split_{i}/kg/reference/data.nt") for i in splits]
    seed_path = bundle / "split_0/kg/seed/data.nt"
    seed = _load(seed_path)

    # The seed is the split-0 reference under the generator's shading: same namespace and mapping.
    shaded_0 = shade_reference_graph(references[0], resource_namespace=KG_RESOURCE, ontology_target_ns=KG_ONTOLOGY)
    check(set(shaded_0) == set(seed), "shading the split-0 reference does not reproduce the split-0 seed")
    seed_content = {t for t in seed if t[1] != SKOS.altLabel}
    check(set(_shade(references[0])) == seed_content, "the seed without its label copies is not the shaded reference")

    source_ontology = Graph().parse(ontology_path)
    ontology, ontology_report = target_ontology(source_ontology)
    ontology.serialize(output / "ontology.ttl", format="turtle")
    ontology_report["coverage"] = ontology_coverage(ontology, seed)

    seed_out = output / "split_0/kg/seed/data.nt"
    seed_out.parent.mkdir(parents=True)
    shutil.copyfile(seed_path, seed_out)
    seed_rows, seed_stats = entity_rows(seed)
    _write_rows(output / "split_0/kg/seed/meta" / VERIFIED_ENTITIES, seed_rows)

    report: dict = {
        "bundle": bundle.name,
        "ontology": ontology_report,
        "seed": {"triples": len(seed), "skos_altLabel_copies": len(seed) - len(seed_content), **seed_stats},
        "splits": [],
    }
    seed_ids = {row.split("\t")[1] for row in seed_rows}
    union = Graph()
    for i in splits:
        union += references[i]
        built_agg = _load(bundle / f"split_{i}/kg/reference/data_agg.nt")
        check(set(built_agg) == set(union), f"split_{i}: data_agg.nt is not the union of reference splits 0..{i}")
        shaded = _shade(union)
        check(not _iris(shaded, DBR) and not _iris(shaded, DBO), f"split_{i}: DBpedia IRIs left after shading")
        check(seed_content <= set(shaded), f"split_{i}: the split-0 seed is not contained in the shaded reference")
        ref_dir = output / f"split_{i}/kg/reference"
        _write_nt(ref_dir / "data_agg.nt", shaded)
        rows, stats = entity_rows(shaded)
        _write_rows(ref_dir / "meta" / VERIFIED_ENTITIES, rows)
        entry = {"split": i, "reference_triples": len(shaded), "entities": stats}
        if i > 0:
            source = bundle / f"split_{i}/sources/rdf/data.nt"
            target = output / f"split_{i}/sources/rdf/data.nt"
            target.parent.mkdir(parents=True)
            shutil.copyfile(source, target)
            documents = bundle / f"split_{i}/sources/json/data"
            if documents.is_dir():
                copied = output / f"split_{i}/sources/json/data"
                shutil.copytree(documents, copied)
                leaked = [f.name for f in sorted(copied.iterdir()) if "dbpedia.org" in f.read_text(encoding="utf-8")]
                check(not leaked, f"split_{i}: JSON documents contain DBpedia IRIs: {leaked[:3]}")
                entry["json_documents"] = sum(1 for _ in copied.iterdir())
            subtract(kgibench, ref_dir / "data_agg.nt", seed_out, ref_dir / "data_agg_eval_noo.nt")
            gold = _load(ref_dir / "data_agg_eval_noo.nt")
            _write_nt(ref_dir / "data_agg_eval_noo.nt", gold)  # kgibench writes in rdflib's set order
            kept_seed = [t for t in gold if t in seed]
            check(all(p in (RDF.type, RDFS.label) for _, p, _ in kept_seed),
                  f"split_{i}: seed content facts left in data_agg_eval_noo.nt")
            new_facts = set(shaded) - set(seed)
            check(new_facts <= set(gold), f"split_{i}: facts beyond the seed missing from data_agg_eval_noo.nt")
            predicates = Counter(str(p) for _, p, _ in gold)
            entry["evaluation_reference"] = {
                "triples": len(gold),
                "new_facts": len(new_facts),
                "seed_labels_and_types_kept": len(kept_seed),
                "rdf_type": predicates[str(RDF.type)],
                "rdfs_label": predicates[str(RDFS.label)],
                "new_facts_pointing_to_seed_entities": sum(1 for _, _, o in new_facts if str(o) in seed_ids),
            }
        report["splits"].append(entry)

    write_no_seed_entities(output, output)
    split0 = {row.split("\t")[1]: row for row in _rows(output / "split_0/kg/reference/meta" / VERIFIED_ENTITIES)}
    for entry in report["splits"][1:]:
        meta = output / f"split_{entry['split']}/kg/reference/meta"
        kept = _rows(meta / NO_SEED_ENTITIES)
        changed = [r for r in kept if r.split("\t")[1] in split0]
        entry["no_seed_entities"] = {
            "rows": len(kept),
            "removed_as_unchanged_split0_rows": len(_rows(meta / VERIFIED_ENTITIES)) - len(kept),
            "split0_entities_kept_with_changed_label_or_type": len(changed),
            "of_which_seed_entities": sum(1 for r in changed if r.split("\t")[1] in seed_ids),
        }

    for i in splits:
        for rel in LOADER_BUNDLES:
            if (output / f"split_{i}" / rel).is_dir():
                (output / f"split_{i}" / rel / "data").mkdir(exist_ok=True)

    report["inputs"] = {
        "bundle_files_sha256": _sha256(bundle / ".odibel/versions/1.sha256") if (bundle / ".odibel/versions/1.sha256").is_file() else None,
        "ontology": {"file": ontology_path.name, "sha256": _sha256(ontology_path)},
        "kgibench": {"commit": _git(kgibench, "rev-parse", "HEAD"), "src_dirty": bool(_git(kgibench, "status", "--porcelain", "--", "src"))},
    }
    (output / "prepare.json").write_text(json.dumps(report, indent=1) + "\n", encoding="utf-8")
    return report


def _rows(path: Path) -> list[str]:
    return [line for line in path.read_text(encoding="utf-8").splitlines()[1:] if line]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1], formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("bundle", type=Path, help="Bundle built by kgi_domain.py (read only)")
    parser.add_argument("ontology", type=Path, help="Aligned Text2KGBench ontology (text2kgbench-v1-dbo)")
    parser.add_argument("output", type=Path, help="Output directory (must not exist)")
    parser.add_argument("--kgibench", type=Path, required=True, help="KGI-Bench checkout with a uv environment")
    args = parser.parse_args(argv)
    report = prepare(args.bundle, args.ontology, args.output, args.kgibench.resolve())
    print(json.dumps({k: v for k, v in report.items() if k != "ontology"} | {
        "ontology": {k: v for k, v in report["ontology"].items() if k != "declarations"}}, indent=1))


if __name__ == "__main__":
    main()
