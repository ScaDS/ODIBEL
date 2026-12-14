"""JSON sources from a per-predicate mapping (``odibel.json-mapping/v1``).

A mapping file names a root class, one mode per predicate and a nesting depth:

- ``value``: literal, written as its lexical form.
- ``nest``: entity outside the root class, nested as an object while the depth allows.
- ``reference``: entity mostly in the root class, always written as its label.
- ``label``: entity-valued predicate of nested entities, written as its label.

Objects in the root class are always written as their label, so documents are trees.
``expressible_triples`` reads a document and its provenance back into the reference
triples it states, which is the source's expressible gold.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

import yaml
from rdflib import Graph, Literal, URIRef
from rdflib.namespace import RDF, RDFS

from pyodibel.operations.rdf.construct import DirectMappingType
from pyodibel.operations.rdf.json_export import build_recursive_json

SCHEMA = "odibel.json-mapping/v1"
MODES = {
    "value": DirectMappingType.LITERAL,
    "nest": DirectMappingType.OBJECT,
    "reference": DirectMappingType.LITERAL,
    "label": DirectMappingType.LITERAL,
}
_INDEX = re.compile(r"^(?P<key>[^\[]+)(?:\[(?P<index>\d+)\])?$")


@dataclass(frozen=True)
class JsonMapping:
    root_class: str
    document_per: str
    max_nesting_depth: int | None
    label_predicate: str
    modes: dict[str, str]  # predicate IRI -> mode

    @classmethod
    def load(cls, path: str | Path) -> "JsonMapping":
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        if raw.get("schema") != SCHEMA:
            raise ValueError(f"{path}: schema must be {SCHEMA}")
        namespace = raw["predicate_namespace"]
        modes = {}
        for name, spec in raw["predicates"].items():
            mode = spec["mode"]
            if mode not in MODES:
                raise ValueError(f"{path}: unknown mode {mode!r} for {name}")
            modes[name if "://" in name else namespace + name] = mode
        return cls(
            root_class=raw["root_class"],
            document_per=raw.get("document_per", "root_class"),
            max_nesting_depth=raw.get("max_nesting_depth"),
            label_predicate=raw.get("label_predicate", str(RDFS.label)),
            modes=modes,
        )

    def direct_mappings(self) -> dict[str, DirectMappingType]:
        mappings = {predicate: MODES[mode] for predicate, mode in self.modes.items()}
        mappings[self.label_predicate] = DirectMappingType.LITERAL
        return mappings

    def predicate_of_key(self) -> dict[str, str]:
        """JSON key -> predicate IRI, as ``build_recursive_json`` derives keys."""
        keys = {}
        for predicate in [*self.modes, self.label_predicate]:
            key = predicate.split("#")[-1] if "#" in predicate else predicate.rstrip("/").split("/")[-1]
            if key in keys and keys[key] != predicate:
                raise ValueError(f"two predicates share the JSON key {key!r}")
            keys[key] = predicate
        return keys


def document_id(uri: str) -> str:
    """File stem of a document: md5 of the root IRI, as in MovieKG."""
    return hashlib.md5(uri.encode("utf-8")).hexdigest()


def root_entities(graph: Graph, root_class: str) -> list[str]:
    return sorted(str(s) for s in graph.subjects(RDF.type, URIRef(root_class)))


def build_documents(
    graph: Graph, mapping: JsonMapping, roots: Iterable[str]
) -> dict[str, tuple[dict[str, Any], dict[str, str]]]:
    """Root IRI -> (document, provenance) for every root with at least one mapped value."""
    label_entities = set(root_entities(graph, mapping.root_class))
    mappings = mapping.direct_mappings()
    documents = {}
    for root in sorted(roots):
        document, provenance = build_recursive_json(
            URIRef(root),
            graph,
            mappings=mappings,
            trace=True,
            max_depth=mapping.max_nesting_depth,
            label_entities=label_entities - {root},
        )
        if document:
            documents[root] = (document, provenance)
    return documents


def expressible_triples(
    graph: Graph, mapping: JsonMapping, document: dict[str, Any], provenance: dict[str, str]
) -> tuple[set[tuple], list[str]]:
    """Reference triples a document states, and the JSON paths that matched no reference triple.

    An entity value (nested or written as a label) states the link and the entity's label.
    A literal value states every reference literal of that subject and predicate with the
    same lexical form.
    """
    keys = mapping.predicate_of_key()
    stated: set[tuple] = set()
    unmatched: list[str] = []

    def walk(node: dict[str, Any], path: str, subject: URIRef) -> None:
        for key, raw in node.items():
            predicate = URIRef(keys[key])
            values = raw if isinstance(raw, list) else [raw]
            for index, value in enumerate(values):
                value_path = f"{path}.{key}[{index}]" if isinstance(raw, list) else f"{path}.{key}"
                source = provenance.get(value_path)
                if source is not None and (subject, predicate, URIRef(source)) in graph:
                    obj = URIRef(source)
                    stated.add((subject, predicate, obj))
                    if isinstance(value, dict):
                        walk(value, value_path, obj)
                    else:
                        stated.update(t for t in graph.triples((obj, RDFS.label, None)) if str(t[2]) == value)
                    continue
                matches = [t for t in graph.triples((subject, predicate, None)) if isinstance(t[2], Literal) and str(t[2]) == str(value)]
                if matches:
                    stated.update(matches)
                else:
                    unmatched.append(value_path)

    walk(document, "$", URIRef(provenance["$"]))
    return stated, unmatched
