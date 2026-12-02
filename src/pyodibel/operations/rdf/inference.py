"""Add ``rdf:type`` triples from the domain and range of each predicate.

``ontology`` must provide ``get_domain_range(predicate_uri) -> (domain, range)``,
which is :meth:`kgcore.api.ontology.Ontology.get_domain_range`.
"""

from __future__ import annotations

from rdflib import Graph, RDF, URIRef


def enrich_type_information(graph: Graph, ontology, type_property: URIRef = RDF.type) -> Graph:
    types: dict[str, list[str]] = {}
    enriched = Graph()

    for subject, predicate, obj in graph:
        domain, range_ = ontology.get_domain_range(str(predicate))
        if domain and isinstance(subject, URIRef):
            types.setdefault(str(subject), []).append(str(domain))
        if range_ and isinstance(obj, URIRef):
            types.setdefault(str(obj), []).append(str(range_))
        enriched.add((subject, predicate, obj))

    for uri, class_uris in types.items():
        for class_uri in class_uris:
            enriched.add((URIRef(uri), type_property, URIRef(class_uri)))
    return enriched
