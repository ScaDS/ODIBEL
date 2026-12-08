#!/usr/bin/env python3
"""
English-label cut of one ontology subgraph, then every KGI split variant.

Variants are the existing ``splits.py`` recipe: 4 subsets, overlap 0.04, seed 42,
forward walk. Subset size is 25, 100, or 250. Hops are 1, 2, or unlimited.
``main_class_scope`` is ``reachable`` or ``seeds``.

Usage:
    uv run resources/text2kgbench/sample_food_en.py \
        data/text2kgbench-webnlg-dbo-rdf/acquisition/dbpedia-subgraph/ont_13_food.nt \
        data/text2kgbench-webnlg-dbo-rdf/kgi-bench/ont_13_food-en \
        --main-class dbo:Food
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from pyodibel.operations.rdf.nt_filter import english_label_filter_nt
from resources.text2kgbench.splits import generate_splits_memory

SIZES = (25, 100, 250)
HOPS = (1, 2, None)
SCOPES = ("reachable", "seeds")


def _variant_name(size: int, hops: int | None, scope: str) -> str:
    hop = "unlimited" if hops is None else str(hops)
    return f"n{size}_hops_{hop}_{scope}"


def _span(values: list[int]) -> str:
    low, high = min(values), max(values)
    if low == high:
        return f"{low:,}"
    return f"{low:,}–{high:,}"


def _smaller_fractions(overlaps: dict) -> list[float]:
    fractions = []
    for value in overlaps.values():
        fractions.append(max(float(value["pct_left"]), float(value["pct_right"])))
    return fractions


def _pct_span(fractions: list[float]) -> str:
    if not fractions:
        return ""
    low, high = min(fractions), max(fractions)
    if abs(low - high) < 1e-9:
        return f"{low:.1%}"
    return f"{low:.1%}–{high:.1%}"


def _summary_row(name: str, stats: dict) -> dict:
    splits = stats["splits"]
    entity_overlap = _smaller_fractions(stats["subgraph_overlaps"])
    food_overlap = _smaller_fractions(stats["subgraph_main_class_overlaps"])
    return {
        "variant": name,
        "seeds": int(stats["subset_size"]),
        "hops": stats["max_hops"],
        "scope": stats["main_class_scope"],
        "entities": _span([int(row["subgraph_entities"]) for row in splits]),
        "main_class_entities": _span([int(row["subgraph_main_class_entities"]) for row in splits]),
        "triples": _span([int(row["subgraph_triples"]) for row in splits]),
        "entity_overlap": _pct_span(entity_overlap),
        "main_class_overlap": _pct_span(food_overlap),
        "splits": splits,
        "entity_overlap_raw": stats["subgraph_overlaps"],
        "food_overlap_raw": stats["subgraph_main_class_overlaps"],
    }


def _class_local_name(main_class: str) -> str:
    return main_class.rstrip(">").rsplit("/", 1)[-1].split(":")[-1]


def _schema_counts(path: Path) -> tuple[int, int]:
    """Distinct ``rdf:type`` objects and distinct predicates in an NT file."""
    type_uri = "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>"
    classes: set[str] = set()
    predicates: set[str] = set()
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            if not line.startswith("<"):
                continue
            subject_end = line.find(">")
            predicate_end = line.find(">", subject_end + 2)
            if predicate_end < 0:
                continue
            predicate = line[subject_end + 2 : predicate_end + 1]
            predicates.add(predicate)
            if predicate == type_uri:
                obj = line[predicate_end + 2 :].strip()
                if obj.endswith("."):
                    obj = obj[:-1].rstrip()
                if obj:
                    classes.add(obj)
    return len(classes), len(predicates)


def _markdown(
    pool: dict[str, int],
    rows: list[dict],
    source: Path,
    main_class: str,
    *,
    class_count: int,
    predicate_count: int,
) -> str:
    local = _class_local_name(main_class)
    lines = [
        f"# {local} English-label sample variants",
        "",
        f"Pool is `{source.name}` with non-English `rdfs:label` triples removed.",
        f"Each variant is 4 splits, overlap 0.04, seed 42, forward walk from `{main_class}`.",
        "Ranges are the minimum and maximum across the four splits.",
        "Overlap is the shared-entity count divided by the smaller split.",
        "",
        (
            f"Pool: {pool['triples']:,} triples kept "
            f"({pool['labels_kept']:,} English labels, {pool['labels_dropped']:,} labels dropped, "
            f"{pool['triples_seen']:,} triples in the source)."
        ),
        f"Classes: {class_count}. Predicates: {predicate_count}.",
        "",
        f"| Variant | Seeds | Hops | Scope | Entities | {local} | Triples | Entity overlap | {local} overlap |",
        "| --- | ---: | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for row in rows:
        lines.append(
            f"| `{row['variant']}` | {row['seeds']} | {row['hops']} | {row['scope']} | "
            f"{row['entities']} | {row['main_class_entities']} | {row['triples']} | "
            f"{row['entity_overlap']} | {row['main_class_overlap']} |"
        )
    lines.append("")
    return "\n".join(lines)


def build(source: Path, output: Path, main_class: str) -> None:
    if output.exists():
        raise SystemExit(f"output exists: {output}")
    output.mkdir(parents=True)
    pool_stats = english_label_filter_nt(source, output / "pool.nt")
    print(
        f"pool triples {pool_stats['triples']:,}  "
        f"labels kept {pool_stats['labels_kept']:,}  dropped {pool_stats['labels_dropped']:,}",
        file=sys.stderr,
    )

    rows = []
    for size in SIZES:
        for hops in HOPS:
            for scope in SCOPES:
                name = _variant_name(size, hops, scope)
                print(name, file=sys.stderr)
                stats = generate_splits_memory(
                    str(output / "pool.nt"),
                    str(output / "variants" / name),
                    main_class,
                    subset_size=size,
                    max_hops=hops,
                    main_class_scope=scope,
                    seed=42,
                )
                rows.append(_summary_row(name, stats))

    class_count, predicate_count = _schema_counts(output / "pool.nt")
    text = _markdown(
        pool_stats,
        rows,
        source,
        main_class,
        class_count=class_count,
        predicate_count=predicate_count,
    )
    (output / "summary.md").write_text(text, encoding="utf-8")
    payload = {
        "pool": pool_stats,
        "seed": 42,
        "num_subsets": 4,
        "overlap_ratio": 0.04,
        "direction": "forward",
        "main_class": main_class,
        "source": source.name,
        "classes": class_count,
        "predicates": predicate_count,
        "variants": rows,
    }
    (output / "summary.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(text)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--main-class", default="dbo:Food", help="dbo:Name or full IRI")
    args = parser.parse_args(argv)
    build(args.source, args.output, args.main_class)


if __name__ == "__main__":
    main()
