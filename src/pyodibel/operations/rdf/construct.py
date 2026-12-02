"""Build a MovieKG subgraph from per-entity N-Triples files.

Each root URI is loaded from a :class:`FileHashStore2`. Predicates in
``direct_mappings`` are kept. ``LITERAL`` mappings replace a URI object with
that entity's ``rdfs:label``. ``OBJECT`` mappings keep the URI and store the
mapped subgraph of the object. ``rdf:type`` is kept only for Film, Person and
Organisation. Recursion stops at depth 5.
"""

from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from enum import Enum
from functools import lru_cache
from typing import Dict, Optional

from rdflib import Graph, Literal, URIRef
from tqdm import tqdm

from pyodibel.operations.rdf.filehashstore import FileHashStore2

logger = logging.getLogger(__name__)

NAMESPACE_DBOnto = "http://dbpedia.org/ontology/"
NAMESPACE_RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
_KEPT_TYPES = (
    f"{NAMESPACE_DBOnto}Film",
    f"{NAMESPACE_DBOnto}Person",
    f"{NAMESPACE_DBOnto}Organisation",
)
_STORE_REGISTRY: dict[int, FileHashStore2] = {}


class DirectMappingType(Enum):
    OBJECT = "object"
    LITERAL = "literal"


def _register_store(store: FileHashStore2) -> int:
    store_id = id(store)
    _STORE_REGISTRY[store_id] = store
    return store_id


@lru_cache(maxsize=200_000)
def _retrieve_cached(uri: str, store_id: int) -> Graph:
    return _STORE_REGISTRY[store_id].retrieve(uri)


@lru_cache(maxsize=200_000)
def _label_cached(uri: str, store_id: int) -> str:
    graph = _retrieve_cached(uri, store_id)
    for subject, predicate, obj in graph:
        if str(subject) == uri and str(predicate) == "http://www.w3.org/2000/01/rdf-schema#label":
            if isinstance(obj, Literal):
                return str(obj)
    return ""


def _map_triple(
    entity_uri: str,
    triple,
    store_id: int,
    dict_map: Dict[str, DirectMappingType],
    depth: int = 0,
    visited: Optional[set] = None,
    writes: Optional[list] = None,
):
    """Return the mapped triple, or None when it is dropped."""
    if visited is None:
        visited = set()
    if depth > 5 or entity_uri in visited:
        return None

    subject, predicate, obj = triple
    if str(subject) != entity_uri:
        return None

    predicate_uri = str(predicate)
    if predicate_uri in dict_map:
        mapping = dict_map[predicate_uri]
        if isinstance(obj, URIRef):
            object_uri = str(obj)
            if mapping == DirectMappingType.LITERAL:
                label = _label_cached(object_uri, store_id)
                if label == "":
                    return None
                return (subject, predicate, Literal(label))
            if mapping == DirectMappingType.OBJECT:
                visited.add(entity_uri)
                object_graph = _retrieve_cached(object_uri, store_id)
                mapped = Graph()
                for object_triple in object_graph:
                    if str(object_triple[1]).endswith("genre"):
                        continue
                    child = _map_triple(
                        object_uri,
                        object_triple,
                        store_id,
                        dict_map,
                        depth + 1,
                        visited,
                        writes,
                    )
                    if child is not None:
                        mapped.add(child)
                visited.remove(entity_uri)
                if len(mapped) == 0:
                    return None
                if writes is not None:
                    writes.append((object_uri, mapped))
                return triple
        if obj is not None and str(obj).strip() != "":
            return triple
        return None

    if predicate_uri == f"{NAMESPACE_RDF}type" and str(obj) in _KEPT_TYPES:
        return triple
    return None


def construct_graph_from_root_uris(
    uris: list[str],
    direct_mappings: Dict[str, DirectMappingType],
    input_store: FileHashStore2,
    output_store: FileHashStore2,
    *,
    max_workers: int = 16,
) -> int:
    """Write one mapped graph per root URI. Returns how many roots produced no triples."""
    store_id = _register_store(input_store)

    def build_graph(uri: str):
        writes: list = []
        source = input_store.retrieve(uri)
        mapped = Graph()
        for triple in source:
            result = _map_triple(uri, triple, store_id, direct_mappings, writes=writes)
            if result is not None and result[2] is not None and str(result[2]).strip() != "":
                mapped.add(result)
        return uri, mapped, writes

    empty = 0
    workers = max(1, min(max_workers, len(uris) or 1))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        built = pool.map(build_graph, uris, chunksize=32)
        for uri, graph, writes in tqdm(built, total=len(uris), desc="Constructing graph from root URIs"):
            if len(graph) == 0:
                empty += 1
                continue
            for child_uri, child_graph in writes:
                output_store.store(child_uri, child_graph)
            output_store.store(uri, graph)
    logger.info("Empty graphs: %s", empty)
    return empty
