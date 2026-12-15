# Decision record: Mean of transportation as the second KGI-Bench domain

Status: proposed, 2026-12-14.

Related issues:
- [#28](https://github.com/ScaDS/ODIBEL/issues/28): domain and recipe selection.
- Vehnem/KGlab#22 (REV-14): does the gap between pipelines change across domains?
- Vehnem/KGlab#13 (REV-05): source-expressible gold.

This record collects what was measured and what is still to be decided, and states the criteria before the pilot runs. Each decision must say why one option was taken over the other.

## Scope of the first release

- **Domains:** MovieKG stays the baseline. Mean of transportation (`ont_11_meanoftransportation`) is the first new domain.
- **Sources:** RDF and JSON. No text source exists for the Text2KGBench domains yet, so text is out of scope for this release.
- **Size:** the 1k version, following MovieKG `film_1k`: subset size 250 per split, 4 splits, overlap 0.04, seed 42. Probes from the existing grid are `n250_hops_1_*`. Size 100 (`n100`) stays a smoke probe only.

## Why Transport (measured 2026-12-14 on the existing probes)

One-hop samples, scope `seeds`, ranges over the four splits:

| n250 | Food | Airport | Transport | MovieKG film_1k |
| --- | --- | --- | --- | --- |
| Triples per split | 1,602–1,805 | 3,768–4,095 | 3,496–3,850 | 16,244–16,638 |
| Content predicates (union of splits / domain inventory) | 14 / 19 | 16 / 22 | 51 / 60 | 23 |
| Predicates covering 90% of content | 4–5 | 7–8 | 19–20 | 11 |
| Content triples per main-class entity | 1.2–1.4 | 5.1–5.3 | 5.4–5.7 | 14.7–15.2 |
| Links / content | 0.70–0.76 | 0.48–0.51 | 0.39–0.44 | 0.28–0.29 |
| Top hub's share of links | 5–6% | 13–14% | 7–11% | 1% |

"Content" excludes `rdf:type` and `rdfs:label`.

What the table shows:
- **Transport** has the broadest schema, the most varied literals (numbers, dates, DBpedia unit datatypes) and flatter hubs, at a size comparable to Airport.
- **Food** has about one content fact per food. Most of its triples describe the reached countries, and a second hop adds only country facts while entity overlap rises to 43–52%.
- **Airport** is concentrated: seven predicates (codes, runway length, location) cover 90%, and one hub (United_States) receives 13–14% of the links.

Properties of Transport to state in the paper:
- **Two schemas under one class.** 57% of the pool's 73,849 entities are `dbo:Ship` (ship predicates: `length`, `status`, `shipBeam`, `shipLaunch`). The other 43% have no subclass type and use road-vehicle predicates (`manufacturer`, `productionStartYear`, `wheelbase`, `transmission`). The samples match the pool (55% ships), so the mix comes from DBpedia, not from the sampling.
- **Unit-typed literals.** The pool has 13,704 `dbpedia.org/datatype/Length` and 6,003 `…/Area` literals. The evaluator needs a literal-equivalence rule for them, as for MovieKG's currency datatypes (REV-04).

## Decision 1: main-class scope, `seeds` or `reachable`

Both variants are built and tested at the 1k size. Everything else stays fixed. Measured on the probes:

| n250, hops 1 | `seeds` | `reachable` |
| --- | --- | --- |
| Main-class entities per split | 250 | 294–332 |
| Triples per split | 3,496–3,850 | 3,931–4,649 |
| Entity overlap | 15.5–17.5% | 14.9–17.7% |
| Main-class overlap | 4.0% (exact) | 4.4–7.1% |
| Vehicle-to-vehicle links kept (all splits) | 2 | 387 |

In the pool, 21,044 triples (4.9% of main-entity content) link two vehicles: `relatedMeanOfTransportation`, `class`, `successor`. `seeds` removes them because the object vehicle is not a seed. `reachable` keeps them, at the cost of extra vehicles and a less exact main-class overlap. For Airport and Food the two scopes coincide, so this decision only matters for Transport.

**Criteria, fixed before the runs:**
1. **Domain fidelity:** predicate coverage and the share of vehicle-to-vehicle links, compared with the pool.
2. **Control:** how far main-class and entity overlap deviate from the 0.04 design.
3. **Source parity:** the share of the reference that the JSON source can express (see Decision 2). With one document per vehicle of the split, it is 99.8–100% in both scopes (see "Generated 1k datasets").
4. **Discrimination against noise:** the difference between two pipelines (KGpipe `rdf_base` and one JSON pipeline) compared with run-to-run spread. PARIS varies between identical runs (Vehnem/KGlab#27), so each configuration runs at least 3 times.
5. **Cost:** generation and evaluation time.

Record the outcome per criterion, and what would have made the other choice. The variant not chosen stays documented as part of the selection study.

## Decision 2: JSON source and reference

**JSON shape.** One document per main-class entity, as in MovieKG, which keeps the tree structure with no cycles.
- Objects that are entities in RDF and lie outside the root class are nested one level deep.
- Objects in the root class (vehicle to vehicle) are not nested. They are written as a reference by label, for example `"relatedMeanOfTransportation": ["Ford Taurus"]`. The fact is kept without a cycle, and linking it is part of the task.
- The builder is `pyodibel.operations.rdf.json_export.build_recursive_json` with a per-predicate OBJECT/LITERAL mapping. It also writes `provenance.json` (JSON path to URI), `verified_links.csv` and `verified_relation_matches.json`, as `bundle_json_source` does for MovieKG.
- The Transport mapping is new and documented here once fixed. It does not need to match MovieKG's JSON, which came from code that is not in Git.

**Coverage.** In MovieKG, JSON covers the whole one-hop reference: in `film_100` split 1, `provenance.json` covers all 292 reference subjects, nested at depth 1. The Transport mapping writes one document per vehicle of the split reference (`document_per: root_class`), so the extra vehicles of `reachable` get documents too. With documents for the seeds only, the JSON source of `reachable` would state 86–91% of the reference (measured in Vehnem/KGlab `src/experiments/kgi-domains`).

**Reference: one full reference plus per-source expressible gold, no combined references.**
- Keep one full reference per split, as now.
- For every source, write its expressible gold: the subset of the reference that the source states.
  - JSON: derived from `provenance.json`, which maps each path to an entity.
  - RDF: the source triples mapped back to the reference namespace.
- For any stage sequence, including mixed RDF and JSON stages, the expected graph after stage *k* is the seed plus the union of the expressible gold of the sources integrated up to stage *k*. The evaluator computes that union, so the work grows linearly with the number of sources.
- Report recall against both the full reference and the expressible gold.

This is the source-expressible gold question of REV-05, applied to the first new domain.

## JSON mapping (2026-12-14)

The mapping is `resources/text2kgbench/json_mappings/meanoftransportation.yaml`. It lists all 58 content predicates of the Transport pool, each with its counts, so the reason for every mode stays next to it.

| Mode | Predicates | Rule |
| --- | ---: | --- |
| `value` | 27 | Literal, written as its lexical form. |
| `nest` | 12 | Entity object of a vehicle, outside the root class, nested at depth 0: `builder`, `manufacturer`, `country`, `assembly`, `owner`, `operator`, `isPartOf`, `powerType`, `engine`, `designCompany`, `launchSite`, `countryOrigin`. |
| `reference` | 5 | Vehicle to vehicle, always written as a label: `relatedMeanOfTransportation`, `successor`, `class`, `comparable`, `bodyStyle`. |
| `label` | 14 | Entity-valued but used on nested entities only (companies, places, countries): `headquarter`, `location`, `parentCompany` and others. Written as a label. |

Two rules apply on top of the per-predicate mode:
- `max_nesting_depth: 1`. Inside a nested object, every entity-valued predicate is written as a label. `country` is a `nest` predicate on vehicles (61% of its uses) and a label inside a nested manufacturer or place.
- An object in the root class is always written as a label, whatever the mode. This covers, for example, the 286 `isPartOf` and 26 `engine` objects that are vehicles.

Together these keep every document a tree.

Label coverage: in both 1k samples, every object entity has an English `rdfs:label` (966 with `seeds`, 1,225 with `reachable`), so no raw DBpedia IRI is written as a fallback. 74 subjects have no label; their documents have no `label` key.

`build_recursive_json` supports both rules since `425c449` (`max_depth`, `label_entities`); `pyodibel.operations.rdf.json_mapping` reads the mapping file.

## Unit datatypes and literal matching

**What is in the data.** `length`, `wheelbase`, `diameter` and `areaTotal` mix `xsd:double` with the DBpedia datatypes `Length` and `Area`:

| Pool | `xsd:double` | `dbpedia.org/datatype/Length` or `/Area` |
| --- | ---: | ---: |
| `length` | 35,102 | 11,312 |
| `wheelbase` | 5,776 | 2,287 |
| `areaTotal` | 2,507 | 6,003 |
| `diameter` | 153 | 105 |

The DBpedia datatypes carry the infobox value without its unit:
- `Alfa_Romeo_159 wheelbase "2700"^^dbt:Length` is millimetres.
- `Opel_Astra… wheelbase "2.517"^^xsd:double` is metres.
- `Australia length "3860"^^dbt:Length` is kilometres.

One fact can also appear several times in the reference:
- `Loth_Loriën_(barquentine) length` is `"48"^^dbt:Length`, `"48.0"^^dbt:Length` and `"48.0"^^xsd:double`.
- `Betim areaTotal` is `"3.460224115408896E8"`, `"3.4285E8"` (`xsd:double`) and `"346"` (`dbt:Area`).

The JSON source carries no datatype at all, so a JSON pipeline sees `"2540"` or `"346"` without knowing the type or the unit.

**How the evaluator compares literals today** (kgpipe_eval pinned by KGI-Bench):
- `align_triples_by_value_embedding` compares the lexical forms of literals with the same subject and predicate, by cosine similarity of `all-MiniLM-L6-v2` embeddings, with threshold 0.5. The datatype is ignored.
- Only the best pair per subject and predicate is aligned.

Measured with that model (2026-12-14):

| Generated | Reference | Similarity | Aligned at 0.5 | Should be |
| --- | --- | ---: | --- | --- |
| `48` | `48.0` | 0.673 | yes | yes |
| `48` | `4.8E1` | 0.135 | no | yes |
| `2540` | `2.54` | 0.211 | no | same quantity in other units |
| `346` | `3.4285E8` | 0.237 | no | same quantity in other units |
| `48` | `84` | 0.715 | yes | no |
| `1995` | `2001` | 0.574 | yes | no |
| `189.96` | `186.8424` | 0.748 | yes | two source values for one ship |

**Proposed rule (for ScaDS/KGI-Bench#10, REV-04):**
1. **Numeric values** are compared as numbers, not embeddings. This covers `xsd` numeric types, the DBpedia unit and currency datatypes, and untyped values that parse as numbers (from JSON). They match when equal within a small relative tolerance (configurable; default exact after parsing, so `48` = `48.0` = `4.8E1`).
2. **Dates and years** are compared as dates (`1995` = `"1995"^^xsd:gYear`), never by embedding.
3. **No unit conversion.** The DBpedia datatypes do not state the unit, so `2700` mm and `2.517` m stay different values. This is a documented property of the DBpedia data, not something the generator can repair.
4. **Gold duplicates.** Reference values for the same subject and predicate that are numerically equal (`48`, `48.0`, `48.0`) count as one fact, so a pipeline is not penalized for producing only one of them. Distinct values (`189.96` and `186.8424`) remain separate facts.
5. **Strings** keep the embedding comparison.

The generator could also rewrite the DBpedia datatypes to `xsd:double` in `data.nt`, as MovieKG 1.2.0 did for its currency types. That makes the RDF consistent but does not fix the units or the JSON side. The evaluator rule is needed either way.

## Generated 1k datasets (2026-12-14)

Both variants are built by one command each from `pool.nt` and the mapping, with `resources/text2kgbench/kgi_domain.py` at `425c449`. They are registered as `data/kgi-bench-transport-1k-seeds` and `data/kgi-bench-transport-1k-reachable` (`.odibel/`, version 1). The data files stay out of Git. Each build takes about 6 seconds and is byte-identical on rerun. The four references of each variant are byte-identical to the probes `n250_hops_1_{seeds,reachable}`.

Coverage per split, from `coverage.md`. Shares exclude `rdf:type`, which JSON does not write; including it, JSON states 77% (`seeds`) and 79% (`reachable`) of all reference triples.

| Split | Scope | Reference triples | Vehicles | Vehicle-to-vehicle links | RDF expressible | JSON documents | JSON expressible |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | `seeds` | 3,497 | 250 | 1 | 100% | 250 | 100% |
| 1 | `seeds` | 3,572 | 250 | 0 | 100% | 250 | 100% |
| 2 | `seeds` | 3,496 | 250 | 0 | 100% | 250 | 100% |
| 3 | `seeds` | 3,850 | 250 | 1 | 100% | 247 | 99.8% |
| 0 | `reachable` | 4,238 | 332 | 119 | 100% | 332 | 100% |
| 1 | `reachable` | 4,107 | 312 | 82 | 100% | 312 | 100% |
| 2 | `reachable` | 3,931 | 294 | 65 | 100% | 294 | 100% |
| 3 | `reachable` | 4,649 | 330 | 121 | 100% | 327 | 99.8% |

Entity overlap: `seeds` 15.5–17.5%, `reachable` 14.9–17.7%. Main-class overlap: `seeds` 4.0%, `reachable` 4.4–7.1%.

What this means for criterion 3 (source parity): with one document per vehicle of the split, both scopes give near-complete parity, so the criterion does not separate them. What separates them are the 387 vehicle-to-vehicle links (criterion 1) and the main-class overlap (criterion 2).

The missing 0.2% in split 3 are three vehicles whose only triple is `rdf:type` (`E131_series__E131-1000_series__1` and two similar `__1` section entities). They get no document.

**Shared local names (#23).** The seed and RDF source of a split share every local name (md5 of the DBpedia IRI), and the RDF sources of two splits share 86–116, as in the Food validation run. An integration system could match entities by IRI suffix. `--iri-salt source` (`sources.py`, `kgi_domain.py`) hashes the source name with the IRI and removes all shared local names between sources and between RDF splits, with 100% RDF expressible coverage kept. Seed IRIs stay identical across splits. It is an option, not used for these datasets, because it changes every source IRI of a release. #23 also proposes keyed HMAC pseudonyms.

## Open

- Whether the pilot runs use `--iri-salt source` (#23). Default: not used, so the datasets match the MovieKG convention.
- Implementing the literal rule in KGI-Bench (ScaDS/KGI-Bench#10), and checking its effect on the MovieKG results.
- Whether the decision-1 pilot runs use KGlab `kglab experiment run`, with one experiment definition per scope.
