#!/usr/bin/env python3
"""
Ontology subgraph of a local DBpedia dump, then the in-memory reachable cut.

The scan and the walk live in ``pyodibel.operations.rdf.nt_filter``. This
script reads one Text2KGBench ontology and calls ``reachable_subgraph_nt``.
``generate_refac.py`` is the Spark counterpart.

Usage:
    uv run resources/text2kgbench/ontology_subgraph.py \
        data/dbpedia-2022.12.01-selected/selected.nt.bz2 \
        data/text2kgbench-v1-dbo/ontologies/13_food_ontology.ttl \
        data/text2kgbench-webnlg-dbo-rdf/acquisition/dbpedia-subgraph/ont_13_food.nt \
        --root-class dbo:Food
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from pyodibel.operations.rdf.nt_filter import reachable_subgraph_nt
from resources.text2kgbench.generate_refac import extract_from_ontology


def _progress(stage: str, seen: int) -> None:
    if seen == 0:
        print(f"{stage}", file=sys.stderr)
        return
    print(f"  {seen:,} triples", file=sys.stderr)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("dump", type=Path)
    parser.add_argument("ontology", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--root-class", required=True, help="dbo:Name or full IRI")
    args = parser.parse_args(argv)

    classes, properties = extract_from_ontology(str(args.ontology))
    stats = reachable_subgraph_nt(
        args.dump,
        args.output,
        classes=classes,
        properties=properties,
        root_class=args.root_class,
        on_progress=_progress,
    )
    print(
        f"seeds {stats['seeds']:,}  reachable {stats['reachable_entities']:,}  "
        f"triples {stats['triples']:,}"
    )


if __name__ == "__main__":
    main()
