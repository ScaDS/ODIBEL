# MovieKG generation

The movie multi-source bundle is the published KGI-Bench-Movie dataset. This page is the runbook for rebuilding what this tree can rebuild, and for comparing that rebuild with the published release. It does not replace the release.

Issue: [#12](https://github.com/ScaDS/ODIBEL/issues/12). Inputs: [#11](https://github.com/ScaDS/ODIBEL/issues/11).

## What is pinned

| Piece | Dataset | Role |
| --- | --- | --- |
| Acquisition snapshot, selections, abstracts, per-entity DBpedia files, both ontologies | `data/moviekg-generation-inputs` | Read by `generate.py`. Version 2, label `stable` (version 2 adds the pre-built `json/`). The payload is not in Git and has no remote copy; see Prerequisites. |
| Published bundles `film_100`, `film_1k`, `film_10k` | Local extract of Zenodo 1.2.0 | Read-only comparison target. Not registered and not checked in. |

The comparison target is a local copy of `inc_movie_kg_datasets.tar.gz` from [10.5281/zenodo.20591150](https://doi.org/10.5281/zenodo.20591150) (concept DOI [10.5281/zenodo.17246357](https://doi.org/10.5281/zenodo.17246357), version 1.2.0, published 2026-06-08). Archive md5 `2c2ca731f7254cb2e4c61bb1390477db`, 206982157 bytes. `tar --diff` against the kgpipe extract reported no differences. The results archive on that record was not used. A checkout may keep the extract at `data/moviekg-v1.2.0`; that path is gitignored, including any `.odibel` files written beside it.

Payload files of registered datasets stay out of Git. `pyodibel data verify --metadata-only` checks those manifests without them.

## What this tree can rebuild

`resources/movie-multi-source-kg/generate.py` rebuilds, for one size:

- `entities/master_entities.csv`
- `split_N/index/entities.csv` (4 splits, overlap ratio 0.04)
- `split_N/sources/text/data/<md5>.txt`
- `ontology.ttl` (a copy of the configured ontology)

With `--graphs` it also rebuilds, per split:
- `kg/reference` and `kg/seed`: `data.nt`, `data/<md5>.nt`, `meta/verified_entities.csv`;
- `kg/reference/data_agg.nt`;
- `kg/seed/meta/verified_matches.csv`;
- `sources/rdf`: data, per-entity files, verified entities and matches;
- `sources/json`: data, `provenance.json`, `verified_links.csv`, `verified_relation_matches.json`;
- `sources/text/meta`.

That is every file of the published bundle. The evaluation files that Zenodo 1.2.0 ships for `film_1k` and `film_10k` are the exception; they come from `pyodibel data no-seed-entities` and `kgibench prepare subtract`.

Reference, seed, RDF and JSON are built by `pyodibel.operations.rdf` (`construct`, `filehashstore`, `inference`, `json_export`) and `pyodibel.datasets.mp_mf.multipart_multisource`. Type enrichment loads the ontology with `kgcore.api.ontology.OntologyUtil`. `kgcore` is a dependency on Python 3.12; `generate.py` raises `RuntimeError` on that path when it is not installed. Text splits do not need it.

`movie.conf` is not read by `generate.py`. The DBpedia ontology mappings used by the RDF path are `DBOnto_DIRECT_MAPPINGS` in `generate.py`.

## Prerequisites

- Checkout with `uv sync`.
- `data/moviekg-generation-inputs` payload present, and checked against the registered checksums:

  ```bash
  uv run pyodibel data verify data/moviekg-generation-inputs   # re-hashes all 101,089 files of version 2
  ```

  The payload is not in Git and has no remote copy. In a clean checkout, copy it from the local origins recorded in `.odibel/dataset.yaml` (`source.local_origin`, `source.json.local_origin`) or from another verified checkout, then run `verify`.
- For a comparison, a local Zenodo 1.2.0 extract at `data/moviekg-v1.2.0` (gitignored). The archive has a top-level `datasets/` folder:

  ```bash
  md5sum inc_movie_kg_datasets.tar.gz   # 2c2ca731f7254cb2e4c61bb1390477db
  mkdir -p data/moviekg-v1.2.0
  tar -xzf inc_movie_kg_datasets.tar.gz -C data/moviekg-v1.2.0 --strip-components=1
  ```
- CPython from `uv` (3.10–3.12). The text rebuild does not start Spark or Java. The graph path needs Python 3.12, which is when `uv sync` installs `kgcore`.

## Configuration

Environment variables (see `resources/movie-multi-source-kg/env.template`; `generate.py` loads the `.env` beside it):

| Variable | Default | Meaning |
| --- | --- | --- |
| `MOVIEKG_INPUTS` | `data/moviekg-generation-inputs` | Acquisition snapshot |
| `DATASET_SELECT` | `small` | `small`, `medium` or `large` |
| `ONTOLOGY_PATH` | `<inputs>/ontology/movie-ontology.ttl` | Copied into the rebuilt bundle |
| `BUNDLE_DIR` | `tmp/moviekg/<select>` | Legacy output path, unused by the CLI |

Sizes are fixed in `generate.py`:

| Select | Selection | Films | Subset size | Pairwise overlap |
| --- | --- | ---: | ---: | ---: |
| `small` | `selections/film_100.txt` | 100 | 25 | 1 film (0.04) |
| `medium` | `selections/film_1k.txt` | 1000 | 250 | 10 films |
| `large` | `selections/film_10k.txt` | 10000 | 2500 | 100 films |

Text and reference filenames are `md5(DBpedia URI)` in UTF-8, plus `.txt` or `.nt`.

## Commands

From the repository root:

```bash
uv run python resources/movie-multi-source-kg/generate.py \
  --select small \
  --output tmp/moviekg/film_100 \
  --compare data/moviekg-v1.2.0/film_100
```

`--compare` checks split entity sets and text bytes against the published bundle and does not write into it. Exit status is 1 when they differ.

`--graphs` also builds reference, seed, RDF and JSON. `--skip` omits one of `text`, `reference`, `seed`, `rdf` or `json` and can be repeated. JSON is copied from `json/` of the inputs (version 2) into the output directory; the acquisition snapshot is not modified.

With `--graphs` and `--compare`, the rebuild is checked against the published bundle in three parts:

- `text`: split indexes, and text names and bytes.
- `graphs`: for each split, reference, seed, RDF and `data_agg.nt` as triple sets (graph-semantic; the per-split RDF namespace is mapped to the seed namespace), and the JSON file names.
- `inventory`: runs only when no bundle is skipped. Every file of the published bundle must exist in the rebuild. Each common file is classified at the first level it meets:
  - `bytes`;
  - `lines`: the same non-empty lines, in any order;
  - `graph`: equal triple sets;
  - `rows`: the same CSV header and rows;
  - `json`: equal parsed JSON;
  - `json_key_names`: parsed JSON equal after path keys are reduced to file names;
  - `differs`.

Exit status is 1 when a graph or index comparison fails, a published file is missing, or a file `differs`.

```bash
uv run python resources/movie-multi-source-kg/generate.py \
  --graphs \
  --select small \
  --output tmp/moviekg/film_100-graphs \
  --compare data/moviekg-v1.2.0/film_100
```

The fuller comparison also checks `film_1k` and `film_10k` indexes and text in place, and compares the published `film_100` graphs:

```bash
uv run python resources/movie-multi-source-kg/compare_release.py \
  --published data/moviekg-v1.2.0 \
  --select small \
  --output tmp/moviekg/film_100 \
  --stats tmp/moviekg/film_100-stats.json
```

`compare_release.py` exits 1 when a rebuilt index or text file disagrees with the published bundle. It describes the published graphs (counts, seed against reference and RDF) and does not rebuild them; use `generate.py --graphs --compare` for that. Measured results are in [MovieKG reproduction](moviekg-reproduction.md).

A fixture test covers the text rebuild and the inventory comparison without the payload:

```bash
uv run pytest resources/movie-multi-source-kg/test_reproduce.py -q
```

## Published layout

```text
film_100/                          film_1k/ and film_10k/ match
  ontology.ttl
  entities/master_entities.csv
  split_N/
    index/entities.csv
    kg/seed/data.nt
    kg/seed/data/*.nt
    kg/reference/data.nt
    kg/reference/data_agg.nt
    kg/reference/data/*.nt
    sources/rdf/data.nt
    sources/rdf/data/*.nt
    sources/json/data/*.json
    sources/text/data/*.txt
    **/meta/
```

Seed IRIs use `http://kg.org/resource/` and `http://kg.org/ontology/`. The RDF source uses `http://kg.org/rdf/<split>/resource/` and `http://kg.org/rdf/<split>/ontology/`. `data_agg.nt` is the running union of reference graphs from split 0 through the current split.

## Limitations

- Since 2026-12-13, rebuilds of `film_100`, `film_1k` and `film_10k` (`--graphs`) write the same lines as Zenodo 1.2.0 in every file they produce; only the line order differs. JSON is copied from `json/` of `moviekg-generation-inputs` version 2. The `film_100` file inventory is complete and passes `--compare` from a clean checkout (2026-12-13, see [MovieKG reproduction](moviekg-reproduction.md#clean-checkout-check-2026-12-13)). Remaining differences: `provenance.json` key paths, and, for entities with two `rdf:type`s, which type appears in `verified_matches.csv` and `verified_entities.csv` (`film_1k`, `film_10k`). The evaluation files for `film_1k` and `film_10k` (`data_agg_eval_noo.nt`, `verified_entities_no_seed.csv`) are not written by `generate.py`. See [MovieKG reproduction](moviekg-reproduction.md#graph-rebuild-2026-12-13).
- The published ontology matches `ontology/movie-ontology.ttl` (`this:product` commented out). It does not match `ontology/movie-ontology-zenodo.ttl` from the older backup, where `this:product` is active.
- `master_entities.csv` has a blank line after every URI. The rebuild does not. Comparison uses the URI set.
- Four `film_100` URIs are DBpedia section duplicates ending in `__1` and have no abstract. The published text splits omit them.
- The Zenodo record declares CC-BY-4.0. The graphs and abstracts are derived from DBpedia and Wikipedia (CC-BY-SA-3.0; Wikipedia text is also under GFDL). The ontology file is the Apache-2.0 KGpipe movie ontology.
- Line order and the type chosen for entities with two `rdf:type`s come from unordered iteration. How many files are byte-identical therefore changes from run to run (`film_100`: 835 and 832 in two runs); the line, graph and row levels do not.
- The `moviekg-generation-inputs` payload (about 4 GB) exists only on the local machine and its backups. A clean checkout elsewhere cannot rebuild without a copy of it.
- The published copy and the Zenodo archive are not modified by these commands.
