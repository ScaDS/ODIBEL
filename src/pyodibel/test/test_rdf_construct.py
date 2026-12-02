"""MovieKG graph construction restored from the deleted rdf_ops package."""

from rdflib import Graph, Literal, Namespace, URIRef
from rdflib.namespace import RDF, RDFS

from pyodibel.operations.rdf.construct import DirectMappingType, construct_graph_from_root_uris
from pyodibel.operations.rdf.filehashstore import FileHashStore2, hash_uri
from pyodibel.operations.rdf.inference import enrich_type_information
from pyodibel.operations.rdf.json_export import build_recursive_json

DBO = Namespace("http://dbpedia.org/ontology/")
DBR = Namespace("http://dbpedia.org/resource/")


def _store(tmp_path, name: str) -> FileHashStore2:
    return FileHashStore2(str(tmp_path / name))


def _film_and_person(store: FileHashStore2) -> tuple[str, str]:
    film = str(DBR.Example_Film)
    person = str(DBR.Example_Person)
    film_graph = Graph()
    film_graph.add((URIRef(film), RDF.type, DBO.Film))
    film_graph.add((URIRef(film), DBO.director, URIRef(person)))
    film_graph.add((URIRef(film), RDFS.label, Literal("Example Film")))
    person_graph = Graph()
    person_graph.add((URIRef(person), RDF.type, DBO.Person))
    person_graph.add((URIRef(person), RDFS.label, Literal("Ada Example")))
    store.store(film, film_graph)
    store.store(person, person_graph)
    return film, person


def test_filehashstore_roundtrip(tmp_path):
    store = _store(tmp_path, "in")
    film, _person = _film_and_person(store)
    loaded = store.retrieve(film)
    assert (URIRef(film), RDFS.label, Literal("Example Film")) in loaded
    assert store.exists(film)
    assert hash_uri(film) == store._path_for(film).rsplit("/", 1)[-1].removesuffix(".nt")


def test_construct_keeps_object_link_and_literal_label(tmp_path):
    source = _store(tmp_path, "in")
    output = _store(tmp_path, "out")
    film, person = _film_and_person(source)
    mappings = {
        str(DBO.director): DirectMappingType.OBJECT,
        str(RDFS.label): DirectMappingType.LITERAL,
    }
    empty = construct_graph_from_root_uris([film], mappings, source, output, max_workers=1)
    assert empty == 0
    built = output.retrieve(film)
    assert (URIRef(film), DBO.director, URIRef(person)) in built
    assert (URIRef(film), RDF.type, DBO.Film) in built
    assert (URIRef(person), RDFS.label, Literal("Ada Example")) in output.retrieve(person)


def test_literal_mapping_replaces_uri_with_label(tmp_path):
    source = _store(tmp_path, "in")
    output = _store(tmp_path, "out")
    film, person = _film_and_person(source)
    mappings = {str(DBO.director): DirectMappingType.LITERAL, str(RDFS.label): DirectMappingType.LITERAL}
    construct_graph_from_root_uris([film], mappings, source, output, max_workers=1)
    built = output.retrieve(film)
    assert (URIRef(film), DBO.director, Literal("Ada Example")) in built
    assert (URIRef(film), DBO.director, URIRef(person)) not in built


def test_enrich_type_information_uses_domain_and_range():
    film = URIRef("http://kg.org/resource/film")
    person = URIRef("http://kg.org/resource/person")
    director = URIRef("http://kg.org/ontology/director")
    graph = Graph()
    graph.add((film, director, person))

    class _Ontology:
        def get_domain_range(self, uri: str):
            if uri == str(director):
                return "http://kg.org/ontology/Film", "http://kg.org/ontology/Person"
            return None, None

    enriched = enrich_type_information(graph, _Ontology())
    assert (film, RDF.type, URIRef("http://kg.org/ontology/Film")) in enriched
    assert (person, RDF.type, URIRef("http://kg.org/ontology/Person")) in enriched


def test_build_recursive_json_follows_object_mapping():
    film = URIRef("http://dbpedia.org/resource/Example_Film")
    person = URIRef("http://dbpedia.org/resource/Example_Person")
    graph = Graph()
    graph.add((film, DBO.director, person))
    graph.add((person, RDFS.label, Literal("Ada Example")))
    document, provenance = build_recursive_json(
        film,
        graph,
        mappings={str(DBO.director): DirectMappingType.OBJECT, str(RDFS.label): DirectMappingType.LITERAL},
        trace=True,
    )
    assert document == {"director": {"label": "Ada Example"}}
    assert provenance["$.director"] == str(person)
