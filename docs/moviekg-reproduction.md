# Reproduction report: MovieKG text splits against Zenodo 1.2.0

Issue: [#12](https://github.com/ScaDS/ODIBEL/issues/12). Recorded 2026-12-02 at `7eb3890` (worktree dirty). CPython 3.12.11. The published files were not modified.

**Result:** indexes, abstracts and the ontology of `film_100`, `film_1k` and `film_10k` match a rebuild from `moviekg-generation-inputs`. On `film_100`, the published seed and reference graphs are the same triple set. The RDF source, after its per-split namespace is rewritten to the seed namespace, is that set minus 42–48 `rdf:type` triples. Reference, seed, RDF and JSON were not regenerated. Update 2026-12-13: a rebuild now writes the same lines as the release in every file it produces (see "Graph rebuild (2026-12-13)").

## Inputs and the published copy

The comparison used the registered acquisition snapshot and a local extract of the Zenodo archive. That extract is not a registered dataset and is not checked in.

| Input | What was used |
| --- | --- |
| `moviekg-generation-inputs` | Selections, abstracts, `ontology/movie-ontology.ttl` |
| Local Zenodo 1.2.0 extract | `film_100`, `film_1k`, `film_10k` (291,019 files, 954,372,050 bytes) |

The archive is `inc_movie_kg_datasets.tar.gz` from [10.5281/zenodo.20591150](https://doi.org/10.5281/zenodo.20591150) (version 1.2.0, md5 `2c2ca731f7254cb2e4c61bb1390477db`, 206,982,157 bytes). `tar --diff` against the kgpipe extract reported no differences. The results tarball on the same record was not used.

## Commands

```bash
uv run python resources/movie-multi-source-kg/compare_release.py \
  --published data/moviekg-v1.2.0 \
  --select small \
  --output tmp/moviekg/film_100 \
  --stats tmp/moviekg/film_100-stats.json
```

`data/moviekg-v1.2.0` is only the local path used for this run. The command writes a `film_100` text bundle and compares it to that tree. It also compares `film_1k` and `film_10k` indexes and text in place, and loads the `film_100` graphs. Exit status was 0.

## Text, indexes, ontology

`build_exact_subsets` (4 splits, overlap ratio 0.04) reproduces every published index. Master URI lists match the selection files in order. `master_entities.csv` has a blank line after every URI (100, 1,000 and 10,000 blanks). The rebuild does not. Comparison uses the URI set. Split indexes have no blank lines.

| Bundle | Films per split | Pairwise shared films | Text files per split | Abstracts absent from a split | Byte mismatches |
| --- | ---: | ---: | --- | ---: | ---: |
| `film_100` | 25 | 1 | 24, 24, 24, 24 | 1, 1, 1, 1 | 0 |
| `film_1k` | 250 | 10 | 244, 245, 242, 247 | 6, 5, 8, 3 | 0 |
| `film_10k` | 2500 | 100 | 2456, 2459, 2464, 2454 | 44, 41, 36, 46 | 0 |

Every present abstract matches the acquisition file byte for byte, and the published filenames are exactly the md5 names of the index URIs that have an abstract. The four `film_100` gaps are the section duplicates with no abstract and no reference file:

- `dbr:Derby_Day_(1952_film)__Derby_Day__1` (split 0)
- `dbr:Werewolf_of_London__Werewolf_of_London__1` (split 1)
- `dbr:A_Study_in_Terror__A_Study_in_Terror__1` (split 2)
- `dbr:Cléo_from_5_to_7__Cléo_from_5_to_7__1` (split 3)

Each `film_100` split has 24 JSON files. Every name is the md5 of an index URI, and one index URI has no JSON file. Those JSON files are intermediate output of the generator, not an acquisition input.

All three `ontology.ttl` files match `moviekg-generation-inputs/ontology/movie-ontology.ttl` (`a645fb81…d3ea`). They do not match `ontology/movie-ontology-zenodo.ttl` from the older backup (`ac274de7…a526`). The only ontology difference between those two input files is that `this:product` is commented out in the file this release ships.

## film_100 graphs

Graphs were parsed as N-Triples and compared as triple sets. RDF IRIs `http://kg.org/rdf/<split>/{resource,ontology}/` were rewritten to `http://kg.org/{resource,ontology}/` before the comparison. The published files were not rewritten.

| Split | Seed triples | Subjects | Person / Company / Film | Seed = reference | `data_agg.nt` = union of references 0..N | RDF triples missing from seed | Seed triples missing from RDF |
| ---: | ---: | ---: | --- | --- | --- | ---: | ---: |
| 0 | 1,668 | 293 | 243 / 27 / 23 | yes | yes (1,668) | 0 | 45 `rdf:type` |
| 1 | 1,708 | 292 | 240 / 31 / 24 | yes | yes (3,240) | 0 | 43 `rdf:type` |
| 2 | 1,761 | 299 | 245 / 32 / 24 | yes | yes (4,801) | 0 | 48 `rdf:type` |
| 3 | 1,664 | 293 | 233 / 36 / 24 | yes | yes (6,195) | 0 | 42 `rdf:type` |

Seed and reference `data.nt` are the same lines on every split. On splits 1–3 the files are byte-identical. On split 0 the line order differs. Per-entity files have the same names. Where the bytes differ (42, 42, 50 and 48 files), the triple sets still match.

Entity correspondence, by md5 of the DBpedia URI:

| Check | Result |
| --- | --- |
| Index films that occur as a seed subject | 24 of 25 on every split. The absent film is the `__1` duplicate above. |
| Same films in the RDF source | 24 of 25 |
| Seed subject local names also present in the RDF source | all of them (293, 292, 299, 293) |
| Shared seed subjects across splits | 17 to 29 (5.8% to 9.9% of the smaller split) |

Split 0 types 23 films while 24 film hashes are subjects. The extra subject is `dbr:The_Toxic_Avenger_(upcoming_film)`, which has an `rdfs:label` and no `rdf:type`. The published seed and reference graphs contain no `skos:altLabel`.

## Graph rebuild (2026-12-02)

`generate.py --graphs` rebuilt `film_100` into `tmp/moviekg/film_100-graphs` and compared it with the local Zenodo extract. Indexes and abstracts match on all four splits. Reference, seed, RDF, the aggregated reference graph and the JSON filenames do not.

Rebuilt reference and seed are the same triple set on each split. Against the published seed, split 0 is 2,032 triples versus 1,668 (529 only in the rebuild, 165 only in the release). The same pattern holds on the other splits. Triples only in the rebuild are mostly `skos:altLabel` and `foaf:name`, then `producer`, `budget`, `gross` and `revenue`. Triples only in the release include `producer` with the same count as the rebuild, plus `rdfs:label`, `rdf:type`, `birthPlace`, `birthDate` and `deathPlace`. `producer`, `budget` and `gross` therefore differ as triples, rather than one side simply having more of them.

Each split writes one JSON file the release does not have, and omits none of the published JSON names.

`generate.py` adds `skos:altLabel` while post-processing. The published graphs contain none. `movie.conf` is still not read. Exact bundle reproduction is not claimed.

## Graph rebuild (2026-12-13)

**Cause of the 2026-12-02 mismatch.** Release 1.0.0 was generated with `generate.py` close to `b1d8568` (2025-09-28). In that version `dbo:producer` is an OBJECT mapping and `foaf:name` is commented out of `DBOnto_DIRECT_MAPPINGS`. Commit `4ce030b` (2025-10-22, "cleaning inc-movie-kg") changed `producer` to LITERAL and turned `foaf:name` back on. Releases 1.1.0 and 1.2.0 are 1.0.0 without its `skos:altLabel` triples. This holds as line sets for seed, reference and RDF on all `film_100` splits, compared against the local 1.0.0 and 1.2.0 extracts in KGpipe `experiments/moviekg/data/`.

**Datatypes.** Per-entity files (`data/<md5>.nt`) keep DBpedia's currency datatypes (`usDollar`, `indianRupee`, `poundSterling`, `canadianDollar`). In every `data.nt` those datatype IRIs are replaced by `xsd:double` as text, with the lexical form unchanged ("1.2E8"). For each `film_100` split and part, `data.nt` equals the line union of its per-entity files after that substitution. `data_agg.nt` is the line union of the previous split's `data_agg.nt` and this `data.nt`. The 2025 code that did this is not in Git. rdflib 7 cannot be used for the step: it rewrites `xsd:double` lexical forms ("120000000.0") when it builds and when it parses them.

**Changes to `generate.py`:**

1. `foaf:name` is off in `DBOnto_DIRECT_MAPPINGS`.
2. `dbo:producer` is OBJECT.
3. `skos:altLabel` is no longer added.
4. `write_bundle_graph` writes `data.nt` with the datatype substitution. `write_aggregate_lines` builds `data_agg.nt` as a text union.
5. JSON is copied from `moviekg-generation-inputs/json/` when that folder exists (version 2 of the dataset). Otherwise it is built, as before, and does not match the release.
6. JSON documents that are `null` (the four `__1` duplicates) are skipped, like `{}`.
7. Gold metadata. `kg/seed/meta/verified_matches.csv` of split *i* lists every IRI that is in the verified entities of seed *i* and seed *j*, for each *j* ≠ *i*, typed from split *i*. Seeds keep the md5 IRI in every split, so shared IRIs are the overlap. `sources/rdf/meta/verified_matches.csv` has the same rows with `split_<i>/kg/rdf` and the `kg.org/rdf/<i>/resource/` namespace on the left. `sources/rdf/meta/verified_entities.csv` lists the typed RDF subjects, with the IRI as label (a commented-out line in `bundle_rdf_source`). `sources/json/meta/verified_relation_matches.json` maps the local name of each mapped `dbo:` property to `http://kg.org/ontology/<name>`.

**Result.** Command: `generate.py --graphs --select small|medium --compare data/moviekg-v1.2.0/<size>`; exit 0. Every file the rebuild writes was then compared with the release by its set of non-empty lines:

| Outcome | `film_100` | `film_1k` |
| --- | ---: | ---: |
| Byte-identical | 835 | 7,631 |
| Same lines, other order (rdflib output order) | 2,946 | 27,565 |
| Different content | 4 | 12 |
| Only in the release | 0 | 15 |

The four `provenance.json` files hold the same entries. Only the key prefix differs: the release has `/home/marvin/project/data/work/json/<md5>`, the rebuild the local input path. On `film_1k`, the eight `verified_matches.csv` files list the same pairs. In 34 rows (17 seed rows and the same 17 RDF rows) the entity has two `rdf:type`s in the seed graph, and the release chose the other one. That choice came from unordered iteration and cannot be reproduced.

The 15 `film_1k` files that only the release has are evaluation files that Zenodo 1.2.0 ships for `film_1k` and `film_10k` but not for `film_100`. Per split they are `kg/reference/data_agg_eval_noo.nt`, `meta/verified_entities_no_seed.csv`, `meta/verified_entities_sp0.csv` and `meta/verified_entities_sp0.csv.sort` (`film_10k` split 3 also has `data_agg_eval_noo2.nt`). `verified_entities_sp0.csv` is split 0's list, and `header + comm -23` of the sorted lists reproduces `verified_entities_no_seed.csv` byte for byte. `pyodibel data no-seed-entities` gives the same output. `data_agg_eval_noo.nt` is `kgibench prepare subtract data_agg.nt split_0/kg/seed/data.nt --keep-labels --keep-types` (equal triple sets on `film_1k` and `film_10k`). `film_10k` (`--select large`, exit 0, 18 minutes): 60,097 files are byte-identical and 191,882 have the same lines in another order. The remaining differences are the four `provenance.json` key paths and, for entities with two `rdf:type`s, which type appears: 344 rows of the seed `verified_matches.csv` (mirrored in the RDF matches), and 15 rows of `verified_entities.csv` (4 seed rows on split 2; 5 and 6 reference rows on splits 2 and 3). The keys of every one of those files match. Only the release has the evaluation files listed above, plus `data_agg_eval.nt` and `data_agg_eval_noo2.nt` on split 3.

The fixture test `resources/movie-multi-source-kg/test_reproduce.py` rebuilds a 100-URI text bundle with no published payload. It does not load the Zenodo extract, and it is not part of the `pyodibel` test suite.

## Clean-checkout check (2026-12-13)

This check follows the runbook ([MovieKG generation](moviekg.md)) for `film_100` in a fresh clone of `od-01-inventory` at `034da9e`, with no uncommitted changes before or after the runs. The interpreter was Python 3.12.11 from `uv sync`.

**Inputs**
- `data/moviekg-generation-inputs`: copied from a working checkout. `uv run pyodibel data verify data/moviekg-generation-inputs` re-hashed all 101,089 files against version 2 and reported `ok`.
- `data/moviekg-v1.2.0`: extracted with `--strip-components=1` from `inc_movie_kg_datasets.tar.gz`, md5 `2c2ca731f7254cb2e4c61bb1390477db`, which is the Zenodo 1.2.0 checksum. Two older archives with the same name in `/data/backups` have other checksums and were not used.

| Command | Exit | Time |
| --- | ---: | ---: |
| `generate.py --graphs --select small --output tmp/moviekg/film_100-graphs --compare data/moviekg-v1.2.0/film_100` | 0 | 21 s |
| `generate.py --select small --output tmp/moviekg/film_100 --compare data/moviekg-v1.2.0/film_100` (text only) | 0 | 0.1 s |
| `compare_release.py --published data/moviekg-v1.2.0 --select small …` | 0 | 1 s |
| `pytest resources/movie-multi-source-kg/test_reproduce.py` (fixture, 3 tests) | 0 | 0.1 s |

**Coverage.** The rebuild writes all 3,785 files of the published `film_100`. No published file is missing, and the rebuild has no extra files. The four `__1` section duplicates (see "Text, indexes, ontology") have no abstract and no JSON in either tree. That is what the generator's per-split "Missing text files: 1" and "Empty json files: 1" messages refer to.

**Equivalence**
- Graphs, compared as triple sets: reference, seed, RDF and `data_agg.nt` are equal on all four splits (1,668 / 1,708 / 1,761 / 1,664 triples in the seeds; 6,195 in `data_agg.nt` of split 3).
- Indexes and text are equal.
- File inventory, by level:

| Level | Files |
| --- | ---: |
| `bytes` | 845 |
| `lines` (same lines, other order) | 2,936 |
| `json_key_names` | 4 |
| `differs` | 0 |

**Residual differences**
1. The four `sources/json/meta/provenance.json` files hold the same 25 entries per split, but their keys are file paths.
   - Release: `/home/marvin/project/data/work/json/<md5>`, a 2025 machine path.
   - Rebuild: `data/moviekg-generation-inputs/json/<md5>`.
   - The files are equal once the keys are reduced to `<md5>`.
2. Line order differs in 2,936 files, because rdflib and set iteration are unordered. So the number of byte-identical files varies between runs (845 here; 835 and 832 in earlier runs). The line-level result does not.
3. Not present in `film_100`, but present in the larger sizes:
   - which type is chosen for entities with two `rdf:type`s (`film_1k`, `film_10k`, "Graph rebuild (2026-12-13)");
   - the evaluation files that the release ships only for `film_1k` and `film_10k`.

**Limitation.** The rebuild needs the `moviekg-generation-inputs` payload, about 4 GB, which is kept only on the local machine and its backups. Outside that machine, a clean checkout can run the fixture test but not the rebuild.
