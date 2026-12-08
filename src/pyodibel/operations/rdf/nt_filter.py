"""Streaming N-Triples filters.

Counterparts of :meth:`pyodibel.operations.rdf.rdf2.rDF2.property_filter` and of
the class-reachable subgraph (``property_filter`` plus
``filter_subgraph_by_entity_classes`` plus ``filter_reachable_from_classes``).
The dump is read as a stream. Only the entity set and the relation index stay
in memory.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable
from pathlib import Path

from pyodibel.operations.rdf.nt_io import iter_nt_file_lines, parse_nt_line
from pyodibel.operations.rdf.reachability import (
    NTripleGraph,
    TraversalDirection,
    reachable_entities_from_seeds,
)
from pyodibel.operations.rdf.uris import RDF_TYPE_URI, RDFS_LABEL_URI, normalize_class_uri

Progress = Callable[[str, int], None]
_EDGE_SKIP = {RDF_TYPE_URI, RDFS_LABEL_URI}


def _term_set(values: Iterable[str]) -> set[str]:
    normalized = {normalize_class_uri(value) for value in values}
    if not normalized:
        raise ValueError("expected at least one URI")
    return normalized


def _prepare_output(path: str | Path) -> Path:
    output = Path(path)
    if output.exists():
        raise ValueError(f"output path already exists: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    return output


def _keep_line(line: str) -> str:
    return line if line.endswith("\n") else line + "\n"


def property_filter_nt(
    input_path: str | Path,
    output_path: str | Path,
    properties: Iterable[str],
    *,
    progress_every: int = 20_000_000,
    on_progress: Progress | None = None,
) -> dict[str, int]:
    """Keep triples whose predicate is in ``properties``. One streaming pass.

    Matching lines are copied through. ``rdf:type`` and ``rdfs:label`` are kept
    only when they are listed in ``properties``.
    """
    allowed = _term_set(properties)
    output = _prepare_output(output_path)
    seen = 0
    kept = 0
    with output.open("w", encoding="utf-8") as handle:
        for line in iter_nt_file_lines(input_path):
            seen += 1
            if on_progress is not None and progress_every and seen % progress_every == 0:
                on_progress("property_filter", seen)
            parsed = parse_nt_line(line)
            if parsed is None or parsed[1] not in allowed:
                continue
            handle.write(_keep_line(line))
            kept += 1
    return {"triples_seen": seen, "triples": kept}


def reachable_subgraph_nt(
    input_path: str | Path,
    output_path: str | Path,
    *,
    classes: Iterable[str],
    properties: Iterable[str],
    root_class: str,
    max_hops: int | None = None,
    direction: TraversalDirection = "forward",
    progress_every: int = 20_000_000,
    on_progress: Progress | None = None,
) -> dict[str, int]:
    """Forward-reachable subgraph of a dump, restricted to ontology classes and relations.

    Pass 1 records entities whose ``rdf:type`` is in ``classes``. Seeds are the
    entities typed ``root_class``. Pass 2 indexes non-literal edges whose
    predicate is in ``properties`` and whose endpoints are both in that entity
    set. ``rdf:type`` and ``rdfs:label`` are not walked. Pass 3 writes triples
    of the reached entities: literals, labels, types in ``classes``, and edges
    whose object was also reached.
    """
    if direction not in ("forward", "backward", "both"):
        raise ValueError(f"unknown direction: {direction}")
    if max_hops is not None and max_hops < 0:
        raise ValueError("max_hops must be >= 0")

    class_set = _term_set(classes)
    relation_set = _term_set(properties) - _EDGE_SKIP
    if not relation_set:
        raise ValueError("properties must contain a relation other than rdf:type and rdfs:label")
    root = normalize_class_uri(root_class)
    if root not in class_set:
        raise ValueError(f"{root} is not in classes")

    output = _prepare_output(output_path)
    entities, seeds = _class_entities(
        input_path,
        class_set,
        root,
        progress_every=progress_every,
        on_progress=on_progress,
    )
    if not seeds:
        raise ValueError(f"no entities of {root} in {input_path}")

    graph, edges = _relation_index(
        input_path,
        entities,
        relation_set,
        direction,
        progress_every=progress_every,
        on_progress=on_progress,
    )
    reachable = reachable_entities_from_seeds(
        graph,
        seeds,
        max_hops=max_hops,
        direction=direction,
    )
    written = _write_reachable(
        input_path,
        output,
        reachable,
        class_set,
        relation_set,
        progress_every=progress_every,
        on_progress=on_progress,
    )
    return {
        "class_entities": len(entities),
        "seeds": len(seeds),
        "edges": edges,
        "reachable_entities": len(reachable),
        "triples": written,
    }


def _scan(
    path: str | Path,
    stage: str,
    *,
    progress_every: int,
    on_progress: Progress | None,
):
    if on_progress is not None:
        on_progress(stage, 0)
    for seen, line in enumerate(iter_nt_file_lines(path), start=1):
        if on_progress is not None and progress_every and seen % progress_every == 0:
            on_progress(stage, seen)
        yield line


def _class_entities(
    path: str | Path,
    class_set: set[str],
    root: str,
    *,
    progress_every: int,
    on_progress: Progress | None,
) -> tuple[set[str], set[str]]:
    entities: set[str] = set()
    seeds: set[str] = set()
    for line in _scan(path, "class_entities", progress_every=progress_every, on_progress=on_progress):
        parsed = parse_nt_line(line)
        if parsed is None or parsed[1] != RDF_TYPE_URI or parsed[2] not in class_set:
            continue
        entities.add(parsed[0])
        if parsed[2] == root:
            seeds.add(parsed[0])
    return entities, seeds


def _relation_index(
    path: str | Path,
    entities: set[str],
    relation_set: set[str],
    direction: TraversalDirection,
    *,
    progress_every: int,
    on_progress: Progress | None,
) -> tuple[NTripleGraph, int]:
    forward: dict[str, set[str]] = defaultdict(set)
    backward: dict[str, set[str]] = defaultdict(set)
    edges = 0
    for line in _scan(path, "relation_edges", progress_every=progress_every, on_progress=on_progress):
        parsed = parse_nt_line(line)
        if parsed is None or parsed[3] or parsed[1] not in relation_set:
            continue
        subject, _predicate, obj, _is_literal = parsed
        if subject not in entities or obj not in entities or subject == obj:
            continue
        if direction in ("forward", "both"):
            forward[subject].add(obj)
        if direction in ("backward", "both"):
            backward[obj].add(subject)
        edges += 1
    graph = NTripleGraph()
    graph.forward = forward
    graph.backward = backward
    return graph, edges


def _write_reachable(
    path: str | Path,
    output: Path,
    reachable: set[str],
    class_set: set[str],
    relation_set: set[str],
    *,
    progress_every: int,
    on_progress: Progress | None,
) -> int:
    kept_properties = relation_set | {RDF_TYPE_URI, RDFS_LABEL_URI}
    written = 0
    with output.open("w", encoding="utf-8") as handle:
        for line in _scan(path, "write", progress_every=progress_every, on_progress=on_progress):
            parsed = parse_nt_line(line)
            if parsed is None or parsed[1] not in kept_properties or parsed[0] not in reachable:
                continue
            _subject, predicate, obj, is_literal = parsed
            if is_literal or (predicate == RDF_TYPE_URI and obj in class_set) or obj in reachable:
                handle.write(_keep_line(line))
                written += 1
    return written


def language_tag(obj: str) -> str | None:
    """Return the language tag of an NT literal, or None when it has none."""
    head, sep, tag = obj.rpartition("@")
    if not sep or not head.endswith('"') or not tag:
        return None
    if not all(character.isalpha() or character == "-" for character in tag):
        return None
    return tag


def is_english_tag(tag: str) -> bool:
    return tag == "en" or tag.startswith("en-")


def english_label_filter_nt(
    input_path: str | Path,
    output_path: str | Path,
) -> dict[str, int]:
    """Copy an NT file, dropping ``rdfs:label`` triples that are not English.

    English is ``@en`` and ``@en-...``. Labels with no language tag are dropped.
    Every other predicate is kept.
    """
    output = _prepare_output(output_path)
    seen = 0
    kept = 0
    labels_kept = 0
    labels_dropped = 0
    with output.open("w", encoding="utf-8") as handle:
        for line in iter_nt_file_lines(input_path):
            parsed = parse_nt_line(line)
            if parsed is None:
                continue
            seen += 1
            if parsed[1] == RDFS_LABEL_URI:
                tag = language_tag(parsed[2])
                if tag is None or not is_english_tag(tag):
                    labels_dropped += 1
                    continue
                labels_kept += 1
            handle.write(_keep_line(line))
            kept += 1
    return {
        "triples_seen": seen,
        "triples": kept,
        "labels_kept": labels_kept,
        "labels_dropped": labels_dropped,
    }
