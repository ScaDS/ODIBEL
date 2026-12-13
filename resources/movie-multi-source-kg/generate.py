from __future__ import annotations

import os
import csv
import json
import re
import shutil
import tempfile
import hashlib
import logging
import argparse
from collections import Counter
from pathlib import Path
from typing import Mapping

from dotenv import load_dotenv
from tqdm import tqdm

from rdflib import Graph, RDF, RDFS, OWL, URIRef

from pyodibel.datasets.mp_mf.multipart_multisource import (
    Dataset,
    EntitiesRow,
    KGBundle,
    LinksRow,
    MatchesRow,
    SourceBundle,
    SourceType,
)
from pyodibel.datasets.mp_mf.overlap_util import build_exact_subsets
from pyodibel.operations.rdf.construct import (
    DirectMappingType,
    construct_graph_from_root_uris,
)
from pyodibel.operations.rdf.filehashstore import FileHashStore2, hash_uri
from pyodibel.operations.rdf.inference import enrich_type_information
from pyodibel.operations.rdf.json_export import build_recursive_json
from pyodibel.operations.rdf.replacer import (
    load_match_clusters_from_ontology as __load_match_clusters_from_Ontology,
    replace_namespace,
    replace_to_namespace,
    replace_with_func_on_namespace,
)

try:
    from kgcore.api.ontology import OntologyUtil
except ImportError:  # kgcore requires Python 3.12 and is skipped on older interpreters
    OntologyUtil = None  # type: ignore[misc, assignment]


def _need_ontology() -> None:
    if OntologyUtil is None:
        raise RuntimeError(
            "Reference, seed, RDF and JSON generation need kgcore.api.ontology.OntologyUtil. "
            "kgcore is a project dependency on Python 3.12. Text splits do not need it."
        )


# ================================================
# Configuration
# ================================================

load_dotenv(Path(__file__).resolve().parent / ".env")

INPUTS = Path(os.getenv("MOVIEKG_INPUTS", "data/moviekg-generation-inputs"))
NUM_SUBSETS = 4
OVERLAP_RATIO = 0.04
SIZES = {
    "small": {"selection": "selections/film_100.txt", "subset_size": 25},
    "medium": {"selection": "selections/film_1k.txt", "subset_size": 250},
    "large": {"selection": "selections/film_10k.txt", "subset_size": 2500},
}

DATASET_SELECT = os.getenv("DATASET_SELECT", "small")
ENTITY_LIST_PATH: Path
ACQ_DIR: Path
BUNDLE_DIR: Path
SUBSET_SIZE: int
ontology_path: Path


def apply_select(select: str | None = None) -> str:
    """Point the generator at data/moviekg-generation-inputs for one size."""
    global DATASET_SELECT, ENTITY_LIST_PATH, ACQ_DIR, BUNDLE_DIR, SUBSET_SIZE, ontology_path
    DATASET_SELECT = select or os.getenv("DATASET_SELECT", "small")
    if DATASET_SELECT not in SIZES:
        raise ValueError(f"Invalid dataset select: {DATASET_SELECT}")
    spec = SIZES[DATASET_SELECT]
    ENTITY_LIST_PATH = INPUTS / spec["selection"]
    SUBSET_SIZE = int(spec["subset_size"])
    ACQ_DIR = INPUTS
    ontology_path = Path(os.getenv("ONTOLOGY_PATH", INPUTS / "ontology" / "movie-ontology.ttl"))
    BUNDLE_DIR = Path(os.getenv("BUNDLE_DIR", f"tmp/moviekg/{DATASET_SELECT}"))
    return DATASET_SELECT

def setup_logging(log_file='pyodibel.log', level=logging.INFO):
    # Get the root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(level)
    # Check if the root logger already has handlers (avoid adding multiple)
    if not root_logger.handlers:
        # Create file handler
        file_handler = logging.FileHandler(log_file)
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        file_handler.setFormatter(formatter)
        # Add the handler to the root logger
        root_logger.addHandler(file_handler)
    else:
        print("Logging already setup")
        # show all handlers
        for handler in root_logger.handlers:
            print(handler)

setup_logging()

# ================================================
# Constants
# ================================================
RAW_DIR = os.getenv("RAW_DIR")

NAMESPACE_DBOnto = "http://dbpedia.org/ontology/"
NAMESPACE_DBProp = "http://dbpedia.org/property/"
NAMESPACE_RDFS = "http://www.w3.org/2000/01/rdf-schema#"
NAMESPACE_RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
NAMESPACE_FOAF = "http://xmlns.com/foaf/0.1/"

DBProp_DIRECT_MAPPINGS: Mapping[str, DirectMappingType] = {
    f"{NAMESPACE_RDFS}label": DirectMappingType.LITERAL, # rdfs:label
    f"{NAMESPACE_FOAF}name": DirectMappingType.LITERAL, # foaf:name

# === Film ===
    f"{NAMESPACE_DBProp}genre": DirectMappingType.LITERAL, # dbp:genre
    f"{NAMESPACE_DBProp}writer": DirectMappingType.LITERAL, # dbp:writer
    f"{NAMESPACE_DBProp}starring": DirectMappingType.LITERAL, # dbp:starring
    f"{NAMESPACE_DBProp}director": DirectMappingType.LITERAL, # dbp:director
    f"{NAMESPACE_DBProp}distributor": DirectMappingType.LITERAL, # dbp:distributor
    f"{NAMESPACE_DBProp}runtime": DirectMappingType.LITERAL, # dbp:runtime
    f"{NAMESPACE_DBProp}producer": DirectMappingType.LITERAL, # dbp:producer
    f"{NAMESPACE_DBProp}budget": DirectMappingType.LITERAL, # dbp:budget
    f"{NAMESPACE_DBProp}gross": DirectMappingType.LITERAL, # dbp:gross
    f"{NAMESPACE_DBProp}cinematography": DirectMappingType.LITERAL, # dbp:cinematography
    f"{NAMESPACE_DBProp}music": DirectMappingType.LITERAL, # dbp:music
    f"{NAMESPACE_DBProp}title": DirectMappingType.LITERAL, # dbp:title

# === Person ===
    f"{NAMESPACE_DBProp}birthDate": DirectMappingType.LITERAL, # dbp:birthDate
    f"{NAMESPACE_DBProp}deathDate": DirectMappingType.LITERAL, # dbp:deathDate
    f"{NAMESPACE_DBProp}birthPlace": DirectMappingType.LITERAL, # dbp:birthPlace
    f"{NAMESPACE_DBProp}deathPlace": DirectMappingType.LITERAL, # dbp:deathPlace
    f"{NAMESPACE_DBProp}occupation": DirectMappingType.LITERAL, # dbp:occupation
    f"{NAMESPACE_DBProp}nationality": DirectMappingType.LITERAL, # dbp:nationality

# === Company ===
    f"{NAMESPACE_DBProp}founded": DirectMappingType.LITERAL, # dbp:founded
    f"{NAMESPACE_DBProp}products": DirectMappingType.LITERAL, # dbp:products
    f"{NAMESPACE_DBProp}industry": DirectMappingType.LITERAL, # dbp:industry
    f"{NAMESPACE_DBProp}revenue": DirectMappingType.LITERAL, # dbp:revenue
    f"{NAMESPACE_DBProp}numEmployees": DirectMappingType.LITERAL, # dbp:numEmployees
    f"{NAMESPACE_DBProp}headquarter": DirectMappingType.LITERAL, # dbp:headquarter
}

DBOnto_DIRECT_MAPPINGS = {
    f"{NAMESPACE_RDFS}label": DirectMappingType.LITERAL, # rdfs:label
    # foaf:name is off, as in b1d8568 (2025-09-28), the code behind release 1.0.0.
    # f"{NAMESPACE_FOAF}name": DirectMappingType.LITERAL, # foaf:name

# === Film ===
    # f"{NAMESPACE_DBOnto}title": DirectMappingType.OBJECT, dbo:title
    f"{NAMESPACE_DBOnto}writer": DirectMappingType.OBJECT, # dbo:writer
    f"{NAMESPACE_DBOnto}starring": DirectMappingType.OBJECT, # dbo:starring
    f"{NAMESPACE_DBOnto}productionCompany": DirectMappingType.OBJECT, # dbo:productionCompany
    f"{NAMESPACE_DBOnto}director": DirectMappingType.OBJECT, # dbo:director
    f"{NAMESPACE_DBOnto}distributor": DirectMappingType.OBJECT, # dbo:distributor
    f"{NAMESPACE_DBOnto}runtime": DirectMappingType.LITERAL, # dbo:runtime
    # OBJECT as in b1d8568; 4ce030b (2025-10-22) changed it to LITERAL after the release.
    f"{NAMESPACE_DBOnto}producer": DirectMappingType.OBJECT, # dbo:producer
    f"{NAMESPACE_DBOnto}budget": DirectMappingType.LITERAL, # dbo:budget
    f"{NAMESPACE_DBOnto}gross": DirectMappingType.LITERAL, # dbo:gross
    f"{NAMESPACE_DBOnto}genre": DirectMappingType.LITERAL, # dbo:genre
    f"{NAMESPACE_DBOnto}cinematography": DirectMappingType.OBJECT, # dbo:cinematography
    f"{NAMESPACE_DBOnto}musicComposer": DirectMappingType.OBJECT, # dbo:musicComposer

# === Person ===
    f"{NAMESPACE_DBOnto}birthDate": DirectMappingType.LITERAL, # dbo:birthDate
    f"{NAMESPACE_DBOnto}deathDate": DirectMappingType.LITERAL, # dbo:deathDate
    f"{NAMESPACE_DBOnto}birthPlace": DirectMappingType.LITERAL, # dbo:birthPlace
    f"{NAMESPACE_DBOnto}deathPlace": DirectMappingType.LITERAL, # dbo:deathPlace
    f"{NAMESPACE_DBOnto}occupation": DirectMappingType.LITERAL, # dbo:occupation
    f"{NAMESPACE_DBOnto}nationality": DirectMappingType.LITERAL, # dbo:nationality
    # f"{NAMESPACE_DBOnto}spouse": DirectMappingType.OBJECT,# dbo:spouse
    # f"{NAMESPACE_DBOnto}child": DirectMappingType.OBJECT,# dbo:child
    # f"{NAMESPACE_DBOnto}award": DirectMappingType.LITERAL, # dbo:award

# === Company ===
    f"{NAMESPACE_DBOnto}foundingDate": DirectMappingType.LITERAL, # dbo:foundingDate
    f"{NAMESPACE_DBOnto}industry": DirectMappingType.LITERAL, # dbo:industry
    f"{NAMESPACE_DBOnto}revenue": DirectMappingType.LITERAL, # dbo:revenue
    f"{NAMESPACE_DBOnto}numberOfEmployees": DirectMappingType.LITERAL, # dbo:numberOfEmployees
    f"{NAMESPACE_DBOnto}headquarter": DirectMappingType.LITERAL, # dbo:headquarter
}

# ================================================
# Functions
# ================================================

# def get_all_properties_from_ontology():
#     graph = Graph()
#     graph.parse(ontology_path, format="turtle")
    
#     results = graph.query("SELECT ?p WHERE { VALUES ?type { owl:ObjectProperty owl:DatatypeProperty } ?p a ?type }")
#     equivalent_properties = graph.query("SELECT ?p WHERE { ?p0 owl:equivalentProperty ?p }")
    
#     predicates = [str(r.get("p")) for r in results] + [str(r.get("p")) for r in equivalent_properties]
#     predicates = list(set(predicates))
#     return predicates

def generate_rdf(entity_list, input_store: FileHashStore2, output_dir, mappings, ns_mapping: dict[str, str] = {}):
    _need_ontology()

    def __generat_hashed_shade(uri: str) -> str:
        return "http://kg.org/resource/" + hashlib.md5(uri.encode()).hexdigest()

        


    tempdir = tempfile.mkdtemp()
    output_store = FileHashStore2(base_dir=tempdir)
    ontology = OntologyUtil.load_ontology_from_file(ontology_path)
    clusters = __load_match_clusters_from_Ontology(ontology)

    construct_graph_from_root_uris(entity_list, mappings, input_store, output_store)

    for file in tqdm(os.listdir(tempdir), desc="Postprocessing"):
        graph = Graph()
        graph.parse(os.path.join(tempdir, file), format="nt")

        graph = replace_to_namespace(graph, clusters, "http://kg.org/ontology/")
        graph = replace_with_func_on_namespace(graph, __generat_hashed_shade, "http://dbpedia.org/resource/")

        for old_namespace, new_namespace in ns_mapping.items():
            graph = replace_namespace(graph, old_namespace, new_namespace)
        
        graph = enrich_type_information(graph, ontology)
        # Release 1.0.0 also copied rdfs:label to skos:altLabel here. Releases 1.1.0 and
        # 1.2.0 are 1.0.0 without those triples, so they are no longer added.
        graph.serialize(os.path.join(output_dir, file), format="nt")
    
    shutil.rmtree(tempdir)

def generate_overlap_xyz(entity_list_path, num_subsets, overlap_ratio, subset_size):
    with open(entity_list_path, "r") as f:
        entity_list = [line.strip() for line in f]

    subsets = build_exact_subsets(entity_list, num_subsets, overlap_ratio, subset_size)
    return subsets

# ================================================
# Bundle functions
# ================================================
def bundle_text_source(bundle: SourceBundle, entity_selection, entity_acq_dir):
    _need_ontology()

    output_dir = bundle.data.dir.as_posix()
    missing_files = []
    empty_files = []
    verfied_uris = []


    for root_uri in tqdm(entity_selection):
        hash = hash_uri(root_uri)
        # copy file from input_dir to output_dir
        try:
            # check input file size > 0
            if os.path.getsize(os.path.join(entity_acq_dir, "text",hash+".txt")) == 0:
                empty_files.append(hash)
                continue
            input_file = os.path.join(entity_acq_dir, "text",hash+".txt")
            output_file = os.path.join(output_dir, hash+".txt")
            shutil.copy(input_file, output_file)
            verfied_uris.append((root_uri, hash))
            # verfied_labels.append((root_uri, label))
        except FileNotFoundError:
            missing_files.append(hash)

    if len(missing_files) > 0:
        print(f"Missing text files: {len(missing_files)}")
    if len(empty_files) > 0:
        print(f"Empty text files: {len(empty_files)}")
    
    bundle.meta.set_entities([EntitiesRow(entity_id=uri, entity_label=uri, entity_type="http://kg.org/ontology/Film", dataset="dataset") for uri, _ in verfied_uris])
    bundle.meta.set_links([LinksRow(doc_id=hash+".txt", entity_id=uri, entity_type="http://kg.org/ontology/Film", dataset="dataset") for uri, hash in verfied_uris])


_DBPEDIA_DATATYPE = re.compile(r"<http://dbpedia\.org/datatype/[^>]+>")
_XSD_DOUBLE = "<http://www.w3.org/2001/XMLSchema#double>"


def write_bundle_graph(graph: Graph, path: Path) -> None:
    """Write a bundle's data.nt the way release 1.0.0 did.

    Per-entity files keep DBpedia's datatypes (usDollar, poundSterling, ...). In
    data.nt every DBpedia datatype IRI is replaced by xsd:double as text, so the
    lexical form stays as published ("1.2E8", not rdflib's "120000000.0"). The
    2025 code is not in Git; this rule reproduces every published film_100 data.nt
    as a line set.
    """
    text = graph.serialize(format="nt")
    Path(path).write_text(_DBPEDIA_DATATYPE.sub(_XSD_DOUBLE, text), encoding="utf-8")


def write_aggregate_lines(previous: Path, current: Path, path: Path) -> None:
    """data_agg.nt: line union of the previous split's data_agg.nt and this data.nt.

    Text-level, because re-parsing xsd:double with rdflib rewrites the lexical form.
    """
    lines = previous.read_text(encoding="utf-8").splitlines() + current.read_text(encoding="utf-8").splitlines()
    Path(path).write_text("".join(f"{line}\n" for line in dict.fromkeys(lines) if line.strip()), encoding="utf-8")


def write_relation_matches(path: Path) -> None:
    """JSON keys are the local names of the mapped DBpedia properties; values are the target IRIs."""
    names = sorted(
        uri.rsplit("/", 1)[1]
        for uri in DBOnto_DIRECT_MAPPINGS
        if uri.startswith(NAMESPACE_DBOnto)
    )
    with open(path, "w") as f:
        json.dump({name: f"http://kg.org/ontology/{name}" for name in names}, f, indent=4)


def _read_entity_types(path: Path) -> dict[str, str]:
    with open(path, encoding="utf-8") as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    return {row["entity_id"]: row["entity_type"] for row in rows}


def set_verified_matches(dataset: Dataset, num_splits: int, with_rdf: bool) -> None:
    """Gold entity matches between the seeds of every pair of splits.

    Seed entities keep the md5 IRI in every split, so a match is an IRI listed in
    the verified entities of both seeds. Rows are typed from split i. The RDF
    source of split i gets the same rows with its own resource namespace on the
    left. Entities with two rdf:types may carry the other type in the release.
    """
    types = {
        i: _read_entity_types(dataset.splits[f"split_{i}"].kg_seed.root / "meta" / "verified_entities.csv")
        for i in range(num_splits)
    }
    for i in range(num_splits):
        rows = [
            MatchesRow(
                left_dataset=f"split_{i}/kg/seed",
                right_dataset=f"split_{j}/kg/seed",
                left_id=uri,
                right_id=uri,
                entity_type=types[i][uri],
            )
            for j in range(num_splits)
            if j != i
            for uri in types[i]
            if uri in types[j]
        ]
        split = dataset.splits[f"split_{i}"]
        split.kg_seed.meta.set_matches(rows)
        if with_rdf:
            split.sources[SourceType.rdf].meta.set_matches([
                row.model_copy(update={
                    "left_dataset": f"split_{i}/kg/rdf",
                    "left_id": row.left_id.replace("http://kg.org/resource/", f"http://kg.org/rdf/{i}/resource/", 1),
                })
                for row in rows
            ])


def bundle_rdf_source(bundle, entity_selection, input_store: FileHashStore2, split_id):
    _need_ontology()

    generate_rdf(
        entity_selection, 
        input_store, 
        bundle.data.dir.as_posix(), 
        DBOnto_DIRECT_MAPPINGS,
        ns_mapping={
            "http://kg.org/resource/": f"http://kg.org/rdf/{split_id}/resource/",
            "http://kg.org/ontology/": f"http://kg.org/rdf/{split_id}/ontology/"
        }
    )
    
    graph = Graph()
    for file in os.listdir(bundle.data.dir):
        if file.endswith(".nt"):
            graph.parse(os.path.join(bundle.data.dir, file), format="nt")

    write_bundle_graph(graph, bundle.root / "data.nt")

    entities_with_types = {}
    for s, _, t in graph.triples((None, RDF.type, None)):
        entities_with_types[str(s)] = str(t)
    
    # As published: the label column repeats the IRI. An entity with two types gets one of them.
    bundle.meta.set_entities([EntitiesRow(entity_id=uri, entity_label=uri, entity_type=entities_with_types[uri], dataset="dataset") for uri in entities_with_types])

def bundle_json_source(bundle: KGBundle, entity_selection, entity_acq_dir):
    _need_ontology()
    missing_files = []
    empty_files = []
    verfied_uris = []

    file_prov = {}
    
    for root_uri in tqdm(entity_selection):
        hash = hash_uri(root_uri)
        input_file = os.path.join(entity_acq_dir, "json", hash+".json")
        output_file = os.path.join(bundle.data.dir.as_posix(), hash+".json")
        prov_file = os.path.join(entity_acq_dir, "json", hash+".prov")

        if os.path.exists(prov_file):
            with open(prov_file, "r") as f:
                prov = json.load(f)
            file_prov[prov_file.split(".")[0]] = prov
        else:
            file_prov[hash] = None

        if not os.path.exists(input_file):
            missing_files.append(hash)
            continue
        with open(input_file, "r", encoding="utf-8") as f:
            document = json.load(f)
        # Entities without data, such as the `__1` section duplicates, are written as
        # {} or null. Release 1.2.0 has no JSON file for them.
        if document in (None, {}):
            empty_files.append(hash)
            continue
        shutil.copy(input_file, output_file)
        verfied_uris.append((root_uri, hash))

    if len(missing_files) > 0:
        print(f"Missing json files: {len(missing_files)}")
    if len(empty_files) > 0:
        print(f"Empty json files: {len(empty_files)}")

    with open(bundle.root/ "meta" / "provenance.json", "w") as f:
        json.dump(file_prov, f, indent=4)

    write_relation_matches(bundle.root / "meta" / "verified_relation_matches.json")

    # TODO use from seed split instead
    # bundle.meta.set_entities([EntitiesRow(entity_id=uri, entity_label=uri, entity_type="http://kg.org/ontology/Film", dataset="dataset") for uri, _ in verfied_uris])
    bundle.meta.set_links([LinksRow(doc_id=hash+".json", entity_id=uri, entity_type="http://kg.org/ontology/Film", dataset="dataset") for uri, hash in verfied_uris])

def bundle_reference(bundle: KGBundle, entity_selection, input_store: FileHashStore2, split_id):
    _need_ontology()

    combined_mappings = DBOnto_DIRECT_MAPPINGS.copy()
    # combined_mappings.update(DBProp_DIRECT_MAPPINGS)

    generate_rdf(entity_selection, input_store, bundle.data.dir.as_posix(), combined_mappings, ns_mapping={
        "http://dbpedia.org/property/": f"http://kg.org/ontology/",
    })
    
    graph = Graph()
    for file in os.listdir(bundle.data.dir):
        if file.endswith(".nt"):
            graph.parse(os.path.join(bundle.data.dir, file), format="nt")

    

    write_bundle_graph(graph, bundle.root / "data.nt")
    if split_id == 0:
        shutil.copy(bundle.root / "data.nt", bundle.root / "data_agg.nt")
    else:
        # agg with previous split
        previouse_reference_data = bundle.root / ".." / ".." / ".." / f"split_{split_id-1}" / "kg/reference/data_agg.nt"
        write_aggregate_lines(previouse_reference_data, bundle.root / "data.nt", bundle.root / "data_agg.nt")
        graph.parse(previouse_reference_data, format="nt")  # entity list below covers all splits so far

    entities_with_types = {}
    for s, _, t in graph.triples((None, RDF.type, None)):
        entities_with_types[str(s)] = str(t)

    entities_with_labels = {}
    for s, _, l in graph.triples((None, RDFS.label, None)):
        entities_with_labels[str(s)] = str(l)
    
    bundle.meta.set_entities([EntitiesRow(entity_id=uri, entity_label=entities_with_labels[uri], entity_type=entities_with_types.get(uri, OWL.Thing), dataset="dataset") for uri in entities_with_labels])


def bundle_seed(bundle: KGBundle, entity_selection, input_store):
    _need_ontology()

    generate_rdf(entity_selection, input_store, bundle.data.dir.as_posix(), DBOnto_DIRECT_MAPPINGS)

    graph = Graph()
    for file in os.listdir(bundle.data.dir):
        if file.endswith(".nt"):
            graph.parse(os.path.join(bundle.data.dir, file), format="nt")
    
    write_bundle_graph(graph, bundle.root / "data.nt")

    entities_with_types = {}
    for s, _, t in graph.triples((None, RDF.type, None)):
        entities_with_types[str(s)] = str(t)

    entities_with_labels = {}
    for s, _, l in graph.triples((None, RDFS.label, None)):
        entities_with_labels[str(s)] = str(l)
    
    bundle.meta.set_entities([EntitiesRow(entity_id=uri, entity_label=entities_with_labels[uri], entity_type=entities_with_types.get(uri, OWL.Thing), dataset="dataset") for uri in entities_with_labels])

# ================================================
# Main tests
# ================================================

BUNDLE_NAMES = ("text", "reference", "seed", "rdf", "json")
_RDF_RESOURCE = re.compile(r"^http://kg.org/rdf/\d+/resource/")
_RDF_ONTOLOGY = re.compile(r"^http://kg.org/rdf/\d+/ontology/")


def build_json_documents(uris: list[str], input_store: FileHashStore2, json_dir: Path) -> None:
    """Write intermediate JSON next to a temporary graph. Does not touch the acquisition snapshot."""
    _need_ontology()
    json_dir.mkdir(parents=True, exist_ok=True)
    tmp = json_dir.parent / "json_tmp"
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir()
    mappings = DBOnto_DIRECT_MAPPINGS.copy()
    construct_graph_from_root_uris(
        uris,
        mappings,
        input_store,
        FileHashStore2(base_dir=tmp.as_posix()),
    )
    for key in mappings:
        mappings[key] = DirectMappingType.LITERAL
    graph = Graph()
    for file in os.listdir(tmp):
        if file.endswith(".nt"):
            graph.parse(os.path.join(tmp, file), format="nt")
    for uri in tqdm(uris, desc="JSON"):
        document, prov = build_recursive_json(uri, graph, mappings=mappings, trace=True)
        stem = hash_uri(uri)
        with open(json_dir / f"{stem}.json", "w", encoding="utf-8") as handle:
            json.dump(document, handle, indent=4)
        with open(json_dir / f"{stem}.prov", "w", encoding="utf-8") as handle:
            json.dump(prov, handle, indent=4)
    shutil.rmtree(tmp)


def generate_bundles(output_dir: Path | None = None, select: str | None = None, skip: set[str] | None = None) -> dict:
    """Build the MovieKG bundles. ``skip`` omits named parts: text, reference, seed, rdf, json."""
    skipped = set(skip or ())
    unknown = skipped - set(BUNDLE_NAMES)
    if unknown:
        raise ValueError(f"Unknown bundle name: {', '.join(sorted(unknown))}")
    if skipped >= set(BUNDLE_NAMES):
        raise ValueError("At least one bundle must be built")

    apply_select(select)
    output_dir = Path(output_dir or BUNDLE_DIR)
    if output_dir.exists():
        raise FileExistsError(f"output already exists: {output_dir}")
    output_dir.mkdir(parents=True)
    shutil.copy(ontology_path, output_dir / "ontology.ttl")

    needs_store = bool({"reference", "seed", "rdf", "json"} - skipped)
    if needs_store:
        _need_ontology()
    input_store = None
    json_acq: Path | None = None
    if needs_store:
        input_store = FileHashStore2(
            base_dir=(ACQ_DIR / "reference").as_posix(),
            cache_enabled=True,
            cache_maxsize=100_000,
            cache_return_copy=False,
        )
    uris = [line.strip() for line in ENTITY_LIST_PATH.read_text(encoding="utf-8").splitlines() if line.strip()]
    built_json = False
    if "json" not in skipped:
        if (ACQ_DIR / "json").is_dir():
            # Registered pre-built JSON: release 1.2.0 copied these files unchanged.
            json_acq = ACQ_DIR
        else:
            json_acq = output_dir / "_json_work"
            build_json_documents(uris, input_store, json_acq / "json")
            built_json = True

    subsets = generate_overlap_xyz(ENTITY_LIST_PATH, NUM_SUBSETS, OVERLAP_RATIO, SUBSET_SIZE)
    dataset = Dataset(root=output_dir)
    dataset.set_entities_master(ENTITY_LIST_PATH.read_text(encoding="utf-8").splitlines(keepends=True))
    dataset.set_splits(0, len(subsets))

    for idx, subset in enumerate(subsets):
        print(f"doing split {idx}")
        split = dataset.splits[f"split_{idx}"]
        split.set_index([
            EntitiesRow(entity_id=uri, entity_label=uri, entity_type="entity", dataset="dataset")
            for uri in subset
        ])
        if "reference" not in skipped:
            split.set_empty_reference()
            bundle_reference(split.kg_reference, subset, input_store, idx)
        if "seed" not in skipped:
            split.set_empty_seed()
            bundle_seed(split.kg_seed, subset, input_store)
        sources = [SourceType[name] for name in ("rdf", "json", "text") if name not in skipped]
        if sources:
            split.set_sources(sources)
        if "text" not in skipped:
            bundle_text_source(split.sources[SourceType.text], subset, ACQ_DIR.as_posix())
        if "rdf" not in skipped:
            bundle_rdf_source(split.sources[SourceType.rdf], subset, input_store, idx)
        if "json" not in skipped:
            bundle_json_source(split.sources[SourceType.json], subset, json_acq.as_posix())
    if "seed" not in skipped:
        set_verified_matches(dataset, len(subsets), with_rdf="rdf" not in skipped)
    if built_json:
        shutil.rmtree(json_acq, ignore_errors=True)
    return {"select": DATASET_SELECT, "output": str(output_dir), "skipped": sorted(skipped)}


def _graph_terms(path: Path) -> set[tuple]:
    graph = Graph()
    graph.parse(path.as_posix(), format="nt")

    def norm(term):
        if isinstance(term, URIRef):
            rewritten = _RDF_ONTOLOGY.sub(
                "http://kg.org/ontology/",
                _RDF_RESOURCE.sub("http://kg.org/resource/", str(term)),
            )
            if rewritten != str(term):
                return URIRef(rewritten)
        return term

    return {(norm(s), norm(p), norm(o)) for s, p, o in graph}


def compare_rebuilt_graphs(rebuilt: Path, published: Path, skip: set[str]) -> list[dict]:
    """Triple-set comparison of rebuilt graphs against a published bundle."""
    rows = []
    kinds = {
        "reference": "kg/reference/data.nt",
        "seed": "kg/seed/data.nt",
        "rdf": "sources/rdf/data.nt",
        "agg": "kg/reference/data_agg.nt",
    }
    for idx in range(NUM_SUBSETS):
        row: dict = {"split": idx}
        for name, relative in kinds.items():
            if name == "agg":
                if "reference" in skip:
                    continue
            elif name in skip:
                continue
            got = rebuilt / f"split_{idx}" / relative
            pub = published / f"split_{idx}" / relative
            rebuilt_terms = _graph_terms(got)
            published_terms = _graph_terms(pub)
            only_rebuilt = rebuilt_terms - published_terms
            only_published = published_terms - rebuilt_terms
            row[name] = {
                "equal": rebuilt_terms == published_terms,
                "rebuilt": len(rebuilt_terms),
                "published": len(published_terms),
                "only_rebuilt": len(only_rebuilt),
                "only_published": len(only_published),
                "only_rebuilt_predicates": dict(Counter(str(p) for _, p, _ in only_rebuilt).most_common(8)),
                "only_published_predicates": dict(Counter(str(p) for _, p, _ in only_published).most_common(8)),
            }
        if "json" not in skip:
            got_names = {path.name for path in (rebuilt / f"split_{idx}" / "sources" / "json" / "data").glob("*.json")}
            pub_names = {path.name for path in (published / f"split_{idx}" / "sources" / "json" / "data").glob("*.json")}
            row["json_names_equal"] = got_names == pub_names
            row["json_only_rebuilt"] = len(got_names - pub_names)
            row["json_only_published"] = len(pub_names - got_names)
        rows.append(row)
    return rows


def test_convert_to_json():
    _need_ontology()
    apply_select()

    def read_uri_list_file(file_path):
        with open(file_path, "r") as f:
            return [line.strip() for line in f.readlines()]
            
    uri_list = read_uri_list_file(ENTITY_LIST_PATH)
    input_store = FileHashStore2(base_dir=(ACQ_DIR / "reference").as_posix(), cache_enabled=True, cache_maxsize=100_000, cache_return_copy=False)
    output_dir_tmp = ACQ_DIR / "json_tmp"
    output_dir = ACQ_DIR / "json"
    print("Configured output directories")
    print(output_dir_tmp)
    print(output_dir)

    shutil.rmtree(output_dir_tmp, ignore_errors=True)
    shutil.rmtree(output_dir, ignore_errors=True)

    os.makedirs(output_dir_tmp, exist_ok=True)
    os.makedirs(output_dir, exist_ok=True)

    mappings = DBOnto_DIRECT_MAPPINGS.copy()

    construct_graph_from_root_uris(
        uri_list,
        mappings, 
        input_store, 
        FileHashStore2(base_dir=output_dir_tmp.as_posix()), 
    )

    for k in mappings.keys():
        mappings[k] = DirectMappingType.LITERAL

    # tmp_store = FileHashStore2(base_dir=output_dir_tmp.as_posix())
    graph = Graph()
    for file in os.listdir(output_dir_tmp):
        if file.endswith(".nt"):
            graph.parse(os.path.join(output_dir_tmp, file), format="nt")
    for uri in tqdm(uri_list):
    # uri="http://dbpedia.org/resource/Black_Hawk_Down_(film)"
        jsondata, prov = build_recursive_json(uri, graph, mappings=mappings, trace=True)
        print(prov)
        with open(os.path.join(output_dir, hash_uri(uri)+".json"), "w") as f:
            json.dump(jsondata, f, indent=4)
        with open(os.path.join(output_dir, hash_uri(uri)+".prov"), "w") as f:
            json.dump(prov, f, indent=4)




# def get_all_entities_with_types(film_subset, seed_dir) -> dict[str, str]:
#     entities_with_types = {}
#     graph = Graph()
#     for file in os.listdir(seed_dir):
#         if file.endswith(".nt"):
#             graph.parse(os.path.join(seed_dir, file), format="nt")

#     for uri in film_subset:
#         subgraph = extract_subgraph_recursive(uri,graph)
#         s, _, t = list(subgraph.triples((None, RDF.type, None)))[0]
#         entities_with_types[str(s)] = str(t)

#     return entities_with_types


# def test_generate_meta_matches():

#     ds = load_dataset(BUNDLE_DIR)

#     splits = ds.splits.values()

#     for left_split in splits:

#         match_rows = []

#         for right_split in splits:
#             if left_split.root.name == right_split.root.name:
#                 continue

#             if left_split.kg_seed is None or right_split.kg_seed is None:
#                 continue

#             from_rdf_graph_path = left_split.kg_seed.root / "data.nt"
#             to_rdf_graph_path = right_split.kg_seed.root / "data.nt"

#             from_rdf_graph = Graph()
#             from_rdf_graph.parse(from_rdf_graph_path.as_posix(), format="nt")
#             to_rdf_graph = Graph()
#             to_rdf_graph.parse(to_rdf_graph_path.as_posix(), format="nt")

#             from_entities = [str(s) for s in from_rdf_graph.subjects(unique=True)]
#             to_entities = [str(s) for s in to_rdf_graph.subjects(unique=True)]
        

#             intersect = set(from_entities) & set(to_entities)

#             intersect_types = {}

#             for intersect_entity in intersect:
#                 et = from_rdf_graph.value(URIRef(intersect_entity), RDF.type)
#                 if et is None:
#                     intersect_types[intersect_entity] = OWL.Thing
#                 else:
#                     intersect_types[intersect_entity] = str(et)

#             intersect_film_entites = [e for e in intersect_types.keys() if "http://kg.org/ontology/Film" == intersect_types[e]]
                
#             print(len(from_entities), len(to_entities))
#             all_ratio = len(intersect) / len(from_entities)
#             film_ratio = len(intersect_film_entites) / len(from_entities)
#             print(f"{left_split.root.name} -> {right_split.root.name}: {all_ratio} {film_ratio}")

#             for uri in intersect_types:
#                 match_rows.append(MatchesRow(
#                     left_dataset=left_split.root.name+"/kg/seed", 
#                     left_id=uri, 
#                     right_dataset=right_split.root.name+"/kg/seed", 
#                     right_id=uri,
#                     entity_type=intersect_types[uri]))
            

#         # seed to seed
#         left_split.kg_seed.meta.set_matches(match_rows)

#         # workaround to set for rdf dataset to seed

#         adapted_match_rows = []
#         for mr in match_rows:
#             idx = left_split.root.name.split("/")[0].split("_")[1]

#             amr = MatchesRow(
#                 left_dataset=mr.left_dataset.replace("kg/seed", "kg/rdf"),
#                 left_id=mr.left_id.replace("kg.org/resource/", f"kg.org/rdf/{idx}/resource/"),
#                 right_dataset=mr.right_dataset,
#                 right_id=mr.right_id,
#                 entity_type=mr.entity_type)

#             adapted_match_rows.append(amr)

#         left_split.sources[SourceType.rdf].meta.set_matches(adapted_match_rows)


# def test_generate_split_matches():
#     # TODO get all entities from reference and calculate overlap with each split

#     ds = load_dataset(BUNDLE_DIR)

#     full_subsets_named: dict[str, dict[str, str]] = {}

#     film_subsets_named: dict[str, list[str]] = {}

#     for split in ds.splits.values():

#         print(split.index.entities_csv.as_posix())
#         film_subsets_named[split.root.name] = list(open(split.index.entities_csv.as_posix()).readlines())

#         reference = split.kg_reference
#         if reference is None:
#             raise ValueError("kg_reference is None")
        

#         pos_entities = reference.meta.entities
#         if pos_entities is None:
#             raise ValueError("pos_entities is None")
        
#         entities = [e.entity_id for e in pos_entities.read_csv()]
        
#         subset = get_all_entities_with_types(entities, reference.data.dir)
#         full_subsets_named[split.root.name] = subset

#     film_subsets = [film_subsets_named[f"split_{i}"] for i in range(len(film_subsets_named))]

#     print(validate_overlaps(film_subsets))

#     from itertools import combinations

#     overlap_ratios = {}

#     matches = []

#     keys = list(full_subsets_named.keys())

#     for i, j in combinations(range(len(keys)), 2):
#         overlap = set(full_subsets_named[keys[i]]) & set(full_subsets_named[keys[j]])
#         for uri in overlap:
#             matches.append(MatchesRow(left_dataset=keys[i], left_id=uri, right_dataset=keys[j], right_id=uri, match_type="exact"))

#         ratio = len(overlap) / len(full_subsets_named[keys[i]])
#         overlap_ratios[f"{keys[i]}-{keys[j]}"] = ratio
    
#     with open(BUNDLE_DIR / "split_match_entities.csv", "w") as f:
#         f.write("left_dataset\tleft_id\tright_dataset\tright_id\n")
#         for match in matches:
#             f.write(f"{match.left_dataset}\t{match.left_id}\t{match.right_dataset}\t{match.right_id}\n")

#     print(overlap_ratios)


def reproduce_text_bundle(output_dir: Path, select: str | None = None, compare_dir: Path | None = None) -> dict:
    """Write split indexes and text sources from the registered acquisition snapshot.

    Compares entity sets and text bytes to a published bundle when ``compare_dir``
    is set. Does not write reference, seed, RDF or JSON.
    """
    apply_select(select)
    output_dir = Path(output_dir)
    if output_dir.exists():
        raise FileExistsError(f"output already exists: {output_dir}")

    uris = [line.strip() for line in ENTITY_LIST_PATH.read_text(encoding="utf-8").splitlines() if line.strip()]
    subsets = build_exact_subsets(uris, NUM_SUBSETS, OVERLAP_RATIO, SUBSET_SIZE)
    output_dir.mkdir(parents=True)
    (output_dir / "entities").mkdir()
    (output_dir / "entities" / "master_entities.csv").write_text(
        "entity_id\n" + "\n".join(uris) + "\n", encoding="utf-8"
    )
    shutil.copy(ontology_path, output_dir / "ontology.ttl")

    report: dict = {"select": DATASET_SELECT, "selection": str(ENTITY_LIST_PATH), "splits": []}
    for idx, subset in enumerate(subsets):
        split = output_dir / f"split_{idx}"
        text_dir = split / "sources" / "text" / "data"
        (split / "index").mkdir(parents=True)
        text_dir.mkdir(parents=True)
        (split / "index" / "entities.csv").write_text(
            "entity_id\n" + "\n".join(subset) + "\n", encoding="utf-8"
        )
        missing: list[str] = []
        empty: list[str] = []
        copied = 0
        for uri in subset:
            name = hash_uri(uri) + ".txt"
            src = ACQ_DIR / "text" / name
            if not src.exists():
                missing.append(uri)
                continue
            if src.stat().st_size == 0:
                empty.append(uri)
                continue
            shutil.copy(src, text_dir / name)
            copied += 1
        entry: dict = {
            "split": idx,
            "entities": len(subset),
            "text": copied,
            "missing": len(missing),
            "empty": len(empty),
        }
        if compare_dir is not None:
            published = {
                line.strip()
                for line in (compare_dir / f"split_{idx}" / "index" / "entities.csv")
                .read_text(encoding="utf-8")
                .splitlines()[1:]
                if line.strip()
            }
            entry["index_equal"] = published == set(subset)
            pub_text = compare_dir / f"split_{idx}" / "sources" / "text" / "data"
            pub_files = {path.name for path in pub_text.glob("*.txt")}
            got_files = {path.name for path in text_dir.glob("*.txt")}
            entry["text_names_equal"] = pub_files == got_files
            mismatches = 0
            for name in pub_files & got_files:
                if (pub_text / name).read_bytes() != (text_dir / name).read_bytes():
                    mismatches += 1
            entry["text_byte_mismatches"] = mismatches
        report["splits"].append(entry)
        print(
            f"split_{idx}: {entry['entities']} entities, {copied} text files, "
            f"{len(missing)} missing"
            + (
                f", index_equal={entry['index_equal']}, text_bytes_mismatch={entry['text_byte_mismatches']}"
                if compare_dir is not None
                else ""
            )
        )
    return report


def compare_existing_text(rebuilt: Path, published: Path) -> list[dict]:
    """Compare indexes and text bytes of an existing rebuild with a published bundle."""
    rows = []
    for idx in range(NUM_SUBSETS):
        subset = [
            line.strip()
            for line in (rebuilt / f"split_{idx}" / "index" / "entities.csv").read_text(encoding="utf-8").splitlines()[1:]
            if line.strip()
        ]
        published_uris = {
            line.strip()
            for line in (published / f"split_{idx}" / "index" / "entities.csv").read_text(encoding="utf-8").splitlines()[1:]
            if line.strip()
        }
        rebuilt_text = rebuilt / f"split_{idx}" / "sources" / "text" / "data"
        published_text = published / f"split_{idx}" / "sources" / "text" / "data"
        rebuilt_names = {path.name for path in rebuilt_text.glob("*.txt")}
        published_names = {path.name for path in published_text.glob("*.txt")}
        mismatches = 0
        for name in rebuilt_names & published_names:
            if (rebuilt_text / name).read_bytes() != (published_text / name).read_bytes():
                mismatches += 1
        rows.append({
            "split": idx,
            "index_equal": published_uris == set(subset),
            "text_names_equal": rebuilt_names == published_names,
            "text_byte_mismatches": mismatches,
        })
    return rows


# Order of the inventory levels, strictest first. A file counts at the first level it meets.
EQUIVALENCE_LEVELS = ("bytes", "lines", "graph", "rows", "json", "json_key_names")


def _sorted_lines(path: Path) -> list[bytes]:
    return sorted(line for line in path.read_bytes().splitlines() if line.strip())


def _csv_rows(path: Path) -> tuple[list[str], list[tuple]]:
    with open(path, newline="", encoding="utf-8") as handle:
        rows = list(csv.reader(handle))
    return (rows[0] if rows else []), sorted(tuple(row) for row in rows[1:])


def _json_key_names(value):
    """Reduce mapping keys that are file paths to their last component (``provenance.json``)."""
    if isinstance(value, dict):
        return {(key.rsplit("/", 1)[-1] if "/" in key else key): _json_key_names(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_key_names(item) for item in value]
    return value


def file_equivalence(rebuilt: Path, published: Path) -> str:
    """The strictest level at which two files agree, or ``differs``.

    ``graph`` compares N-Triples as triple sets (per-split RDF namespaces mapped
    to the seed namespace), ``rows`` compares CSV header and row multiset,
    ``json`` compares parsed JSON, and ``json_key_names`` compares parsed JSON
    after reducing path keys to file names.
    """
    if rebuilt.read_bytes() == published.read_bytes():
        return "bytes"
    if _sorted_lines(rebuilt) == _sorted_lines(published):
        return "lines"
    suffix = published.suffix
    if suffix == ".nt":
        return "graph" if _graph_terms(rebuilt) == _graph_terms(published) else "differs"
    if suffix == ".csv":
        return "rows" if _csv_rows(rebuilt) == _csv_rows(published) else "differs"
    if suffix == ".json":
        got = json.loads(rebuilt.read_text(encoding="utf-8"))
        pub = json.loads(published.read_text(encoding="utf-8"))
        if got == pub:
            return "json"
        if _json_key_names(got) == _json_key_names(pub):
            return "json_key_names"
    return "differs"


def compare_file_inventory(rebuilt: Path, published: Path, limit: int = 50) -> dict:
    """Check that the rebuild has every published file and classify each common file."""
    def listing(root: Path) -> set[str]:
        return {path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file()}

    got, pub = listing(rebuilt), listing(published)
    levels: Counter = Counter()
    by_level: dict[str, list[str]] = {}
    for name in sorted(got & pub):
        level = file_equivalence(rebuilt / name, published / name)
        levels[level] += 1
        by_level.setdefault(level, []).append(name)
    return {
        "published_files": len(pub),
        "rebuilt_files": len(got),
        "only_published": sorted(pub - got)[:limit],
        "only_published_count": len(pub - got),
        "only_rebuilt": sorted(got - pub)[:limit],
        "only_rebuilt_count": len(got - pub),
        "levels": {level: levels[level] for level in (*EQUIVALENCE_LEVELS, "differs") if levels[level]},
        "examples": {level: names[:limit] for level, names in by_level.items() if level not in ("bytes", "lines")},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Rebuild MovieKG splits from the registered inputs.")
    parser.add_argument("--select", choices=tuple(SIZES), default=os.getenv("DATASET_SELECT", "small"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--compare", type=Path, default=None, help="Published bundle to compare against. Read only.")
    parser.add_argument(
        "--graphs",
        action="store_true",
        help="Build reference, seed, RDF, JSON and text. Without this flag only text and indexes are rebuilt.",
    )
    parser.add_argument(
        "--skip",
        action="append",
        choices=BUNDLE_NAMES,
        default=[],
        help="Bundle to omit when --graphs is set. Repeat for each omitted bundle.",
    )
    args = parser.parse_args()
    if args.skip and not args.graphs:
        parser.error("--skip is used with --graphs")
    if not args.graphs:
        report = reproduce_text_bundle(args.output, args.select, args.compare)
        ok = all(
            split.get("index_equal", True) and split.get("text_names_equal", True) and split.get("text_byte_mismatches", 0) == 0
            for split in report["splits"]
        )
        if args.compare is not None and not ok:
            raise SystemExit(1)
        return

    skipped = set(args.skip)
    report = generate_bundles(args.output, args.select, skipped)
    print(json.dumps(report))
    if args.compare is None:
        return
    failed = False
    if "text" not in skipped:
        text = compare_existing_text(args.output, args.compare)
        print(json.dumps({"text": text}))
        failed = not all(
            split["index_equal"] and split["text_names_equal"] and split["text_byte_mismatches"] == 0
            for split in text
        )
    graphs = compare_rebuilt_graphs(args.output, args.compare, skipped)
    print(json.dumps({"graphs": graphs}, indent=2))
    failed = failed or any(
        not row.get(name, {}).get("equal", True)
        for row in graphs
        for name in ("reference", "seed", "rdf", "agg")
        if name in row
    )
    failed = failed or any(row.get("json_names_equal") is False for row in graphs)
    if not skipped:
        inventory = compare_file_inventory(args.output, args.compare)
        print(json.dumps({"inventory": inventory}, indent=2))
        failed = failed or inventory["only_published_count"] > 0 or "differs" in inventory["levels"]
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
