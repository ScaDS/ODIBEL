"""JSON projection of a mapped RDF graph.

Only predicates present in ``mappings`` are emitted. ``LITERAL`` uses
``rdfs:label`` for a URI object. ``OBJECT`` recurses. With ``trace=True`` the
second return value maps each JSON path to the URI it came from.

``max_depth`` limits nesting: an ``OBJECT`` value is nested only while the
current depth (0 for the root document) is below it, deeper it is written as
its label. Entities in ``label_entities`` are always written as their label,
for example the root class, so a document never nests another root entity.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional

from rdflib import BNode, Graph, Literal, URIRef
from rdflib.namespace import RDFS

from pyodibel.operations.rdf.construct import DirectMappingType

JsonDict = dict[str, Any]
Provenance = dict[str, str]


def build_recursive_json(
    subject: str | URIRef | BNode,
    graph: Graph,
    visited: Optional[set[str]] = None,
    mappings: Optional[Mapping[str, DirectMappingType]] = None,
    trace: bool = False,
    max_depth: Optional[int] = None,
    label_entities: Optional[set[str]] = None,
    _depth: int = 0,
) -> tuple[Optional[JsonDict], Optional[Provenance]]:
    if visited is None:
        visited = set()

    def as_literal_values(obj) -> tuple[list[str], Optional[str]]:
        if isinstance(obj, URIRef):
            labels = [str(label) for _, _, label in graph.triples((obj, RDFS.label, None))]
            return (labels or [str(obj)]), str(obj)
        if isinstance(obj, BNode):
            return [str(obj)], str(obj)
        if isinstance(obj, Literal):
            return [str(obj)], None
        return [str(obj)], None

    def process_value(predicate: URIRef, obj):
        mapping = mappings.get(str(predicate)) if mappings else None
        if mapping == DirectMappingType.LITERAL:
            values, source = as_literal_values(obj)
            return values, [source] * len(values), [None] * len(values)
        nestable = (max_depth is None or _depth < max_depth) and not (
            label_entities is not None and str(obj) in label_entities
        )
        if mapping == DirectMappingType.OBJECT and isinstance(obj, (URIRef, BNode)) and not nestable:
            values, source = as_literal_values(obj)
            return values, [source] * len(values), [None] * len(values)
        if mapping == DirectMappingType.OBJECT and isinstance(obj, (URIRef, BNode)):
            nested, child_prov = build_recursive_json(
                obj, graph, visited, mappings, trace, max_depth, label_entities, _depth + 1
            )
            if nested not in (None, {}, ""):
                return [nested], [str(obj)], [child_prov if trace else None]
            values, _source = as_literal_values(obj)
            return values, [str(obj)] * len(values), [None] * len(values)
        if mapping == DirectMappingType.OBJECT:
            return [str(obj)], [None], [None]
        source = str(obj) if isinstance(obj, (URIRef, BNode)) else None
        return [str(obj)], [source], [None]

    subject_id = str(subject)
    if subject_id in visited:
        return None, ({} if trace else None)
    visited.add(subject_id)

    node = subject if isinstance(subject, (URIRef, BNode)) else URIRef(subject_id)
    result: JsonDict = {}
    provenance: Provenance = {}
    if trace:
        provenance["$"] = str(node)

    buckets: dict[str, list[Any]] = {}
    bucket_sources: dict[str, list[Optional[str]]] = {}
    bucket_children: dict[str, list[Optional[Provenance]]] = {}

    for _, predicate, obj in graph.triples((node, None, None)):
        if mappings and str(predicate) not in mappings:
            continue
        predicate_uri = str(predicate)
        key = predicate_uri.split("#")[-1] if "#" in predicate_uri else predicate_uri.rstrip("/").split("/")[-1]
        values, sources, children = process_value(predicate, obj)
        if not values:
            continue
        buckets.setdefault(key, [])
        bucket_sources.setdefault(key, [])
        bucket_children.setdefault(key, [])
        seen = {repr(value) for value in buckets[key]}
        for value, source, child in zip(values, sources, children):
            if value in (None, {}, "", []):
                continue
            rendered = repr(value)
            if rendered in seen:
                continue
            seen.add(rendered)
            buckets[key].append(value)
            bucket_sources[key].append(source)
            bucket_children[key].append(child)

    for key, values in buckets.items():
        sources = bucket_sources[key]
        children = bucket_children[key]
        if len(values) == 1:
            value = values[0]
            result[key] = value
            value_path = f"$.{key}"
            if trace and sources[0]:
                provenance[value_path] = sources[0]
            if trace and isinstance(value, dict) and children[0]:
                for child_path, child_source in children[0].items():
                    if child_path == "$":
                        provenance[value_path] = child_source
                    elif child_path.startswith("$"):
                        provenance[child_path.replace("$", value_path, 1)] = child_source
                    else:
                        provenance[f"{value_path}{child_path}"] = child_source
            continue
        result[key] = values
        if not trace:
            continue
        for index, (value, source, child) in enumerate(zip(values, sources, children)):
            element_path = f"$.{key}[{index}]"
            if source:
                provenance[element_path] = source
            if isinstance(value, dict) and child:
                for child_path, child_source in child.items():
                    if child_path == "$":
                        provenance[element_path] = child_source
                    elif child_path.startswith("$"):
                        provenance[child_path.replace("$", element_path, 1)] = child_source
                    else:
                        provenance[f"{element_path}{child_path}"] = child_source

    if not result:
        return None, ({} if trace else None)
    return result, (provenance if trace else None)
