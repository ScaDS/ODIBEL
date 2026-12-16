# KGI-Bench Data Generation

This document describes how to build **domain-specific KGI-Bench** (Knowledge Graph Integration Benchmark) datasets from **DBpedia** data and **Text2KGBench subontologies**.

The pipeline lives in [`resources/text2kgbench/`](../resources/text2kgbench/) and produces overlapping multi-source benchmark bundles in the same style as the movie-KG integration benchmark: a hidden reference graph per split, plus shaded seed and RDF source graphs for integration evaluation.

[Development Versions](https://service.scadsai.uni-leipzig.de/kgs/data/kgi-bench/text2kg%2B/latest/)

## Overview

```mermaid
flowchart LR
  A[DBpedia NT dump] --> B[generate_refac.py]
  C[Text2KGBench ontology TTL] --> B
  B --> D[property_filter NT]
  D --> E[subgraph.py]
  E --> F[reachable NT]
  F --> G[splits.py]
  G --> H[reference bundles]
  H --> I[sources.py]
  I --> J[seed + RDF sources]
```

| Step | Script | Input | Output |
|------|--------|-------|--------|
| 1 | `generate_refac.py` | Full DBpedia dump + ontology TTL | Property- and class-filtered subgraph |
| 2 | `subgraph.py` | Property-filtered NT | Class-rooted reachable subgraph |
| 3 | `splits.py` | Reachable NT | Overlapping splits with reference KGs |
| 4 | `sources.py` | Splits directory | Shaded seed and RDF source graphs |

Run scripts from the repository root with `uv run resources/text2kgbench/<script>.py ...`, or `cd resources/text2kgbench` and use the shorter paths shown in examples below.

## Prerequisites

- **DBpedia dump** as N-Triples (`.nt` or `.nt.bz2`): dataset `dbpedia-2022.12.01-selected`, or for small validation runs the minidump `dbpedia-2022.12.01-mini-food-celestial-politics-en-s42` (see [Datasets](datasets.md) and `resources/dbpedia-slice/`).
- **Text2KGBench ontology** in Turtle (`.ttl`) whose classes and properties map to DBpedia URIs via `owl:equivalentClass` / `owl:equivalentProperty`, named like `13_food_ontology.ttl`. The upstream Text2KGBench TTLs have no such mapping; dataset `text2kgbench-v1-dbo` adds it by name matching against the DBpedia ontology (`resources/text2kgbench/align_ontologies.py`):

  ```bash
  uv run resources/text2kgbench/align_ontologies.py \
    data/text2kgbench-v1 data/dbpedia-ontology-2022.12.05 data/text2kgbench-v1-dbo
  ```
- **Java 17** for local Spark runs (`sdk use java 17.0.16-tem` or equivalent).
- **Python environment** managed with `uv` from the ODIBEL project root.

### Available Text2KGBench ontologies

| ID | Domain |
|----|--------|
| 1 | University |
| 2 | Musical work |
| 3 | Airport |
| 4 | Building |
| 5 | Athlete |
| 6 | Politician |
| 7 | Company |
| 8 | Celestial body |
| 9 | Astronaut |
| 10 | Comics character |
| 11 | Mean of transportation |
| 12 | Monument |
| 13 | Food |
| 14 | Written work |
| 15 | Sports team |
| 16 | City |
| 17 | Artist |
| 18 | Scientist |
| 19 | Film |

For each domain, choose the **primary DBpedia class** as the root/main class (e.g. `dbo:Food` for ontology 13, `dbo:WrittenWork` for ontology 14). This class is used in steps 2 and 3.

## Step 1 — Ontology-driven property filtering (`generate_refac.py`)

[`generate_refac.py`](../resources/text2kgbench/generate_refac.py) reads a Text2KGBench ontology and extracts DBpedia classes and properties. It then filters a DBpedia dump to:

1. Triples whose predicate is in the ontology property set (plus `rdf:type` and `rdfs:label`).
2. Entities whose types fall within the ontology class set.

**Usage:**

```bash
uv run resources/text2kgbench/generate_refac.py \
  <input_path> \
  <output_path> \
  <ontology_path> \
  [name_prefix]
```

**Example (food domain, local paths):**

```bash
uv run resources/text2kgbench/generate_refac.py \
  data/dbpedia-2022.12.01-mini-food-celestial-politics-en-s42/data.nt.bz2 \
  ./data/text2kgbench/subgraphs \
  data/text2kgbench-v1-dbo/ontologies/13_food_ontology.ttl
```

If `name_prefix` is omitted, it is derived from the ontology filename (e.g. `13_food_ontology.ttl` → `ont_13`).

**Outputs** under `<output_path>/<name_prefix>_subgraph/`:

| File | Description |
|------|-------------|
| `property_filter/` | Filtered N-Triples (Spark `part-*` text files) |
| `property_filter_schema/` | CSV schema graph derived from the filtered triples |

Existing outputs are skipped on re-run. When using the in-memory engine in later steps, merge `property_filter/part-*` into a single `.nt` file first (see step 2).

## Step 2 — Reachable subgraph extraction (`subgraph.py`)

[`subgraph.py`](../resources/text2kgbench/subgraph.py) takes the property-filtered graph and extracts the **class-rooted reachable subgraph**. Starting from all entities of the root class (e.g. `dbo:Food`), it follows resource edges to include indirectly connected entities (cities, countries, etc.) and keeps all triples whose subject is in that reachable set.

**Optional preprocessing:** For English-only benchmarks, strip non-`@en` language tags from literals before this step:

```bash
cat property_filter/* \
  | grep -Pv '@(?!en\b)[a-z]+' \
  > property_filter_clean.nt
```

**Usage:**

```bash
uv run resources/text2kgbench/subgraph.py \
  <input_path> \
  <output_path> \
  --root-class <dbo:Class or full URI> \
  [--engine memory|spark] \
  [--max-hops N] \
  [--direction forward|backward|both]
```

**Example:**

```bash
uv run resources/text2kgbench/subgraph.py \
  ./data/text2kgbench/subgraphs/ont_13_subgraph/property_filter_clean.nt \
  ./data/text2kgbench/subgraphs/ont_13_subgraph/reachable.nt \
  --root-class dbo:Food \
  --engine memory
```

- **`--engine memory`** (default): in-process adjacency traversal; suitable for medium graphs on a single machine.
- **`--engine spark`**: distributed traversal via `rDF2` on Spark; use for large graphs or cluster runs.

The output path must not already exist.

## Step 3 — Overlapping splits and reference graphs (`splits.py`)

[`splits.py`](../resources/text2kgbench/splits.py) builds **overlapping entity splits** in the movie-KG style. It samples seed entities from the main class, creates several subsets with controlled overlap, and writes a **reference knowledge graph** per split by reachability expansion from each seed set.

**Usage:**

```bash
uv run resources/text2kgbench/splits.py \
  <input_path> \
  <output_dir> \
  --main-class <dbo:Class or full URI> \
  --subset-size <N> \
  [--num-subsets 4] \
  [--overlap-ratio 0.04] \
  [--engine memory|spark] \
  [--main-class-scope reachable|seeds] \
  [--max-hops N] \
  [--seed 42]
```

**Example:**

```bash
uv run resources/text2kgbench/splits.py \
  ./data/text2kgbench/subgraphs/ont_14_subgraph/reachable.nt \
  ./data/text2kgbench/splits/ont_14_writtenwork \
  --main-class dbo:WrittenWork \
  --num-subsets 4 \
  --overlap-ratio 0.04 \
  --subset-size 2500 \
  --engine memory
```

**Key parameters:**

- **`--subset-size`**: number of main-class seed entities per split (required).
- **`--overlap-ratio`**: target fraction of shared seeds between split pairs (default `0.04`).
- **`--main-class-scope`**:
  - `reachable` (default): the reference keeps every entity the walk reaches, including further entities of the main class.
  - `seeds`: entities of the main class are limited to the seed set. Entities of other classes still enter through the walk.

**Output layout:**

```
<output_dir>/
  entities/master_entities.csv          # all main-class entities in input
  split_0/
    index/entities.csv                  # seed entities for this split
    kg/reference/
      data.nt                           # per-split reference graph
      data_agg.nt                       # cumulative reference (splits 0..N)
      meta/verified_entities.csv
  split_1/
    ...
```

The output directory must not already exist. The script prints seed and subgraph overlap statistics on completion.

## Sample variants

The reachable subgraph of a whole domain is the pool. The variants below are smaller reference graphs drawn from that pool. They are size probes. None of them is a chosen KGI-Bench bundle.

The proposed choice of domain, size and scope, the criteria behind it, and the JSON and reference design are in [KGI-Bench Transport decision](kgi-transport-decision.md) ([#28](https://github.com/ScaDS/ODIBEL/issues/28)).

[`sample_food_en.py`](../resources/text2kgbench/sample_food_en.py) writes one directory per domain under `data/text2kgbench-webnlg-dbo-rdf/kgi-bench/`. Derived domains are Airport, Building, Mean of transportation, Food, and City. Each directory has `pool.nt`, `variants/<name>/`, and `summary.md`. The summary states the class count and the predicate count of the pool once, then the range across the four splits of each variant. Copies of those summaries sit in `data/text2kgbench-webnlg-dbo-rdf/.odibel/`.

### English labels

`pool.nt` is the domain subgraph with non-English `rdfs:label` triples removed. A label is kept when its language tag is `en` or starts with `en-`. Labels with no language tag are dropped. Every other predicate is kept. On these domains the labels are most of the triples, so this cut is what makes the pool small enough to split in memory.

### Overlapping seed splits

Each variant calls `splits.py` in memory. The main-class entities are shuffled with seed 42. `build_exact_subsets` then builds 4 subsets with overlap 0.04. The walk is forward. A reference triple is kept when its subject was reached and the object is a literal, a type, or another reached entity.

The three axes, and the 18 directories they produce:

| Axis | Values | What changes |
| --- | --- | --- |
| `--subset-size` | 25, 100, 250 | Main-class seeds per split. 25 and 250 are the MovieKG small and medium subset sizes. 100 is the subset size of the food minidump run. |
| `--max-hops` | 1, 2, unlimited | How far the forward walk goes from the seeds. Unlimited follows every ontology relation, so countries and places become a shared hub and entity overlap rises well above the seed overlap. |
| `--main-class-scope` | `reachable`, `seeds` | `reachable` keeps main-class entities found along the walk, such as a food reached as an ingredient. `seeds` leaves those out. Other classes stay. With `seeds`, main-class overlap stays at 4%. |

Seed overlap is 4% in every variant, because overlap is applied to the seeds before the walk. Directory names are `n<size>_hops_<hops>_<scope>`, for example `n100_hops_1_seeds`.

### Distribution-preserving downsampling

The 18 variant directories come from the seed splits above. [`sampling.py`](../resources/text2kgbench/sampling.py) exposes a separate pair of strategies in `pyodibel.operations.sample`.

- **`subgraph`** samples entities stratified by `rdf:type` and a degree bin, then keeps every outgoing triple of the selected entities. Degree is the number of outgoing triples, or the number of distinct predicates.
- **`stratified`** samples triples so predicate frequencies stay close to the source. `composite` stratification also groups by the types of the subject and the object. The sample is a set of triples, not the neighborhood of a seed.

Both run through Spark (`rDF2`). A KGI reference is the neighborhood of a seed set, produced by the split walk above.

## Step 4 — Shaded source graphs (`sources.py`)

[`sources.py`](../resources/text2kgbench/sources.py) derives **integration sources** from the reference bundles produced by `splits.py`. It rewrites entity and ontology URIs into shaded namespaces (same approach as [`resources/movie-multi-source-kg/generate.py`](../resources/movie-multi-source-kg/generate.py)):

| Output | Namespace pattern | Role |
|--------|-------------------|------|
| `split_N/kg/seed/data.nt` | `http://kg.org/resource/{md5}` | Seed KG source |
| `split_N/sources/rdf/data.nt` | `http://kg.org/rdf/N/...` | Split-scoped RDF source |

**Usage:**

```bash
uv run resources/text2kgbench/sources.py <splits_dir> [--split N] [--overwrite]
```

**Example:**

```bash
uv run resources/text2kgbench/sources.py \
  ./data/text2kgbench/splits/ont_14_writtenwork
```

Each split also gets `meta/verified_entities.csv` under `kg/seed/` and `sources/rdf/`.

**Source IRI salt (`--iri-salt`).** The default `none` uses `md5(DBpedia IRI)` as local name, as MovieKG does. Seed and RDF sources then share local names, so a system could match entities by IRI suffix (#23). `--iri-salt source` hashes `<source>|<IRI>` instead:
- `<source>` is `seed` for every seed, so seed entities keep one IRI across splits;
- it is `split_N/sources/rdf` for the RDF source of split N.

Local names then differ between sources and between splits. Each salted graph gets `meta/iri_map.tsv` (shaded IRI, DBpedia IRI) as gold. The salt is the source name, so anyone can reproduce the mapping, and a system that knows the scheme and the DBpedia IRIs could recover it. It removes suffix matching, not the information itself. `kgi_domain.py` takes the same option. The released datasets use `none`.

## Step 5 — One domain variant with JSON source and expressible gold (`kgi_domain.py`)

[`kgi_domain.py`](../resources/text2kgbench/kgi_domain.py) runs steps 3 and 4 in memory on a domain pool (`kgi-bench/ont_<stem>-en/pool.nt`), then adds:

- a JSON source per split from a per-predicate mapping (`resources/text2kgbench/json_mappings/*.yaml`, schema `odibel.json-mapping/v1`). It writes one document per root-class entity, nested to `max_nesting_depth`, with root-class objects always written as labels. `sources/json/meta/` holds `provenance.json`, `verified_links.csv` and `verified_relation_matches.json`, as in MovieKG;
- per-source expressible gold in the reference namespace: `sources/{rdf,json}/meta/expressible.nt`;
- `coverage.json` and `coverage.md`: reference size, root entities, root-to-root links and expressible shares per split.

```bash
uv run resources/text2kgbench/kgi_domain.py \
  data/text2kgbench-webnlg-dbo-rdf/kgi-bench/ont_11_meanoftransportation-en/pool.nt \
  resources/text2kgbench/json_mappings/meanoftransportation.yaml \
  data/kgi-bench-transport-1k-seeds --scope seeds          # --subset-size 250 --max-hops 1 are the defaults
```

The output is byte-identical on rerun. The Transport 1k variants and their coverage are described in [the Transport decision record](kgi-transport-decision.md#generated-1k-datasets-2026-12-14).

The reference of a built variant uses DBpedia IRIs, and its entity files have three columns. For incremental RDF integration and the KGI-Bench movie preset, [`kgi_incremental.py`](../resources/text2kgbench/kgi_incremental.py) writes a separate build in the MovieKG layout. It does not change the variant:

```bash
uv run resources/text2kgbench/kgi_incremental.py \
  data/kgi-bench-transport-1k-seeds \
  data/text2kgbench-v1-dbo/ontologies/11_meanoftransportation_ontology.ttl \
  data/kgi-bench-transport-1k-seeds-incremental --kgibench ../KGI-Bench
```

The build contains `ontology.ttl` (the Text2KGBench terms with a DBpedia equivalent, as `kg.org` terms), the split-0 seed, the RDF sources and the JSON source documents (copies; the JSON `meta/` identity maps are left out), and per split: a cumulative reference in the seed's namespace, `data_agg_eval_noo.nt` (`kgibench prepare subtract --keep-labels --keep-types` against the seed) and `verified_entities[_no_seed].csv` with four columns. `prepare.json` records the checks, the counts and what was dropped. The reference leaves out the `skos:altLabel` copy of every label that `sources.py` adds to seed and sources, as in MovieKG. It is registered as `kgi-bench-transport-1k-{seeds,reachable}-incremental`, version 3 (version 1 included the copies; version 2 had no JSON documents).

## End-to-end example (ontology 13 — Food)

```bash
# 1. Filter DBpedia by ontology classes and properties (Spark; writes a part-file directory)
uv run resources/text2kgbench/generate_refac.py \
  data/dbpedia-2022.12.01-selected/selected.nt.bz2 \
  ./data/text2kgbench/subgraphs \
  data/text2kgbench-v1-dbo/ontologies/13_food_ontology.ttl

# 1b. Merge Spark part files into one NT for the in-memory engine (optional @en filter)
cat ./data/text2kgbench/subgraphs/ont_13_subgraph/property_filter/* \
  | grep -Pv '@(?!en\b)[a-z]+' \
  > ./data/text2kgbench/subgraphs/ont_13_subgraph/property_filter.nt

# 2. Extract reachable subgraph from dbo:Food
uv run resources/text2kgbench/subgraph.py \
  ./data/text2kgbench/subgraphs/ont_13_subgraph/property_filter.nt \
  ./data/text2kgbench/subgraphs/ont_13_subgraph/reachable.nt \
  --root-class dbo:Food \
  --engine memory

# 3. Build four overlapping splits
uv run resources/text2kgbench/splits.py \
  ./data/text2kgbench/subgraphs/ont_13_subgraph/reachable.nt \
  ./data/text2kgbench/splits/ont_13_food \
  --main-class dbo:Food \
  --subset-size 2500 \
  --engine memory

# 4. Generate shaded seed and RDF sources
uv run resources/text2kgbench/sources.py \
  ./data/text2kgbench/splits/ont_13_food
```

## Running on a Spark cluster

For large DBpedia dumps, run `generate_refac.py` via `spark-submit`. Build wheels and dependencies for **Python 3.10** (the default in the project Spark image), even if local development uses 3.12:

```bash
SPARK_PYTHON=3.10

uv build --python $SPARK_PYTHON

uv export --format requirements.txt --no-dev --no-hashes \
  --prune pyspark --no-emit-package pyodibel --python $SPARK_PYTHON \
  -o /tmp/spark-deps.txt
uv pip install --python $SPARK_PYTHON --target dist/deps --python-version 3.10 \
  -r /tmp/spark-deps.txt
cd dist/deps && zip -r ../deps.zip . && cd ../..
```

```bash
spark-submit \
  --master yarn \
  --py-files dist/pyodibel-0.1.0-py3-none-any.whl,dist/deps.zip \
  --driver-memory 8g \
  --executor-memory 16g \
  resources/text2kgbench/generate_refac.py \
  hdfs:///path/to/selected.nt.bz2 \
  hdfs:///path/to/subgraphs \
  hdfs:///path/to/13_food_ontology.ttl
```

Use `--engine spark` on `subgraph.py` and `splits.py` when the intermediate graphs are too large for in-memory processing. A dump that does not fit in memory can be filtered in one stream with `property_filter_nt`, or cut to the class-reachable subgraph with `reachable_subgraph_nt`, both in `pyodibel.operations.rdf.nt_filter`.

## Environment variables

Scripts accept paths via CLI arguments or a `.env` file in `resources/text2kgbench/`:

| Variable | Used by |
|----------|---------|
| `INPUT_PATH` | `generate_refac.py`, `subgraph.py`, `splits.py` |
| `OUTPUT_PATH` | `generate_refac.py`, `subgraph.py`, `splits.py`, `sources.py` |
| `ROOT_CLASS` | `subgraph.py` |
| `MAIN_CLASS` | `splits.py` |
| `SUBSET_SIZE` | `splits.py` |
| `SPLITS_DIR` | `sources.py` |

## Artifact names

`data/text2kgbench-webnlg-dbo-rdf` holds the files for turning the DBpedia-WebNLG track into a KGI-bench dataset. `acquisition/<source>/` is one acquired source. `kgi-bench/ont_<stem>-en/` holds an English-label pool and the split-size probes. Derived domains: Airport, Building, Mean of transportation, Food, and City.

| Path | Source | What it holds |
| --- | --- | --- |
| `acquisition/text2kgbench/triples/ont_<n>_<name>.nt` | Text2KGBench | That ontology's triples in `dbr:` and `dbo:`. |
| `acquisition/text2kgbench/mentions.jsonl` | Text2KGBench | The sentences, and the link from each sentence to those triples. |
| `acquisition/text2kgbench/unresolved.jsonl` | Text2KGBench | Sentence triples that did not become an NT triple. |
| `acquisition/dbpedia-subgraph/ont_<n>_<name>.nt` | DBpedia dump | Forward reachable subgraph from that ontology's root class. Derived for ontologies 3, 4, 11, 13, and 16. |
| `kgi-bench/ont_<stem>-en/` | English labels of that subgraph | `pool.nt` plus 18 split variants. Counts are in `summary.md`. |
| `acquisition/dbpedia-abstracts/text/<md5>.txt` | DBpedia abstracts | English abstract of a resolved triple subject. Not derived yet. |

The abstract filename is the md5 of the DBpedia resource IRI in UTF-8, plus `.txt`, the same rule as `moviekg-generation-inputs`. The subjects are the resolved `subject` IRIs in `mentions.jsonl`. Registered datasets that generation also reads stay outside this directory: `text2kgbench-v1`, `text2kgbench-v1-dbo`, `dbpedia-ontology-2022.12.05`, and `dbpedia-2022.12.01-selected`.

## Related scripts

- **`sampling.py`**: optional downsampling of an NT file while preserving class/degree or relation distributions. Use when a reachable subgraph is still too large before splitting.
- **`crawl.py`**: fetches web resources for source acquisition (separate from the RDF pipeline above).
- **`benchmark_rdf.py`**: writes the DBpedia-WebNLG triples (`train` and `ground_truth`, which is the test split; there is no validation split) as `dbo:` / `dbr:` N-Triples. Relations follow the name link in `align_ontologies.py`. Subjects and entity objects must occur in the local dump (`selected.nt.bz2`), by local name or a unique English label. Output: `data/text2kgbench-webnlg-dbo-rdf/acquisition/text2kgbench/triples/ont_<n>_<name>.nt`, one file per ontology. DBpedia abstracts are a separate source, `acquisition/dbpedia-abstracts/text/`, and are not written.
- **`ontology_subgraph.py`**: reads one Text2KGBench ontology and calls `reachable_subgraph_nt` in `pyodibel.operations.rdf.nt_filter`. That streams `selected.nt.bz2`, indexes the ontology relations in memory, and writes the forward walk from the root class. Derived files: `ont_3_airport.nt` (15,498 airports, 33,680 reached, 1,250,657 triples), `ont_4_building.nt` (168,934 buildings, 243,301 reached, 4,112,670 triples), `ont_11_meanoftransportation.nt` (73,849 vehicles, 90,018 reached, 1,744,493 triples), `ont_13_food.nt` (8,911 foods, 12,765 reached, 469,338 triples), `ont_16_city.nt` (25,557 cities, 27,907 reached, 1,427,231 triples). `property_filter_nt` in the same module is the one-pass predicate filter. `sample_food_en.py` keeps `@en` labels and writes the 18 split variants under `kgi-bench/`.
- **`validate_run.py`**: checks a small run of steps 1 to 4 against independent recomputations and writes overlap measurements as JSON. The validation run for issue #21 is `data/text2kgbench-ont13-food-mini-en-s42/.odibel/report.md`.

Further cluster-specific notes are in [`resources/text2kgbench/athena-ops/README.md`](../resources/text2kgbench/athena-ops/README.md).
