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
3. **Source parity:** the share of the reference that the JSON source can express (see Decision 2). With `seeds` this should be close to 100%. With `reachable`, the extra vehicles' own facts are not in the JSON.
4. **Discrimination against noise:** the difference between two pipelines (KGpipe `rdf_base` and one JSON pipeline) compared with run-to-run spread. PARIS varies between identical runs (Vehnem/KGlab#27), so each configuration runs at least 3 times.
5. **Cost:** generation and evaluation time.

Record the outcome per criterion, and what would have made the other choice. The variant not chosen stays documented as part of the selection study.

## Decision 2: JSON source and reference

**JSON shape.** One document per main-class entity, as in MovieKG, which keeps the tree structure with no cycles.
- Objects that are entities in RDF and lie outside the root class are nested one level deep.
- Objects in the root class (vehicle to vehicle) are not nested. They are written as a reference by label, for example `"relatedMeanOfTransportation": ["Ford Taurus"]`. The fact is kept without a cycle, and linking it is part of the task.
- The builder is `pyodibel.operations.rdf.json_export.build_recursive_json` with a per-predicate OBJECT/LITERAL mapping. It also writes `provenance.json` (JSON path to URI), `verified_links.csv` and `verified_relation_matches.json`, as `bundle_json_source` does for MovieKG.
- The Transport mapping is new and documented here once fixed. It does not need to match MovieKG's JSON, which came from code that is not in Git.

**Coverage.** In MovieKG, JSON covers the whole one-hop reference: in `film_100` split 1, `provenance.json` covers all 292 reference subjects, nested at depth 1. With `reachable`, the extra vehicles get no document of their own, so the JSON source expresses less than the RDF source.

**Reference: one full reference plus per-source expressible gold, no combined references.**
- Keep one full reference per split, as now.
- For every source, write its expressible gold: the subset of the reference that the source states.
  - JSON: derived from `provenance.json`, which maps each path to an entity.
  - RDF: the source triples mapped back to the reference namespace.
- For any stage sequence, including mixed RDF and JSON stages, the expected graph after stage *k* is the seed plus the union of the expressible gold of the sources integrated up to stage *k*. The evaluator computes that union, so the work grows linearly with the number of sources.
- Report recall against both the full reference and the expressible gold.

This is the source-expressible gold question of REV-05, applied to the first new domain.

## Open

- The Transport JSON predicate mapping (OBJECT or LITERAL per predicate).
- The literal-equivalence rule for DBpedia unit datatypes in KGI-Bench.
- Whether the decision-1 pilot runs use KGlab `kglab experiment run`, with one experiment definition per scope.
