# Food English-label sample variants

Pool is `acquisition/dbpedia-subgraph/ont_13_food.nt` with non-English `rdfs:label` triples removed.
Each variant is 4 splits, overlap 0.04, seed 42, forward walk from `dbo:Food`.
Ranges are the minimum and maximum across the four splits.
Overlap is the shared-entity count divided by the smaller split.

Pool: 68,484 triples kept (24,494 English labels, 400,854 labels dropped, 469,338 triples in the source).

Classes: 8. Predicates: 19.

| Variant | Seeds | Hops | Scope | Entities | Foods | Triples | Entity overlap | Food overlap |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- |
| `n25_hops1_reachable` | 25 | 1 | reachable | 53–57 | 31–37 | 223–243 | 9.4%–18.9% | 5.9%–12.9% |
| `n25_hops1_seeds` | 25 | 1 | seeds | 44–49 | 25 | 177–209 | 8.3%–15.6% | 4.0% |
| `n25_hops2_reachable` | 25 | 2 | reachable | 154–224 | 37–44 | 797–1,372 | 26.0%–40.0% | 8.1%–27.0% |
| `n25_hops2_seeds` | 25 | 2 | seeds | 135–212 | 25 | 706–1,315 | 28.0%–39.3% | 4.0% |
| `n25_hops_unlimited_reachable` | 25 | unlimited | reachable | 2,079–2,097 | 39–47 | 12,913–13,004 | 97.9%–98.2% | 23.4%–31.7% |
| `n25_hops_unlimited_seeds` | 25 | unlimited | seeds | 2,063–2,075 | 25 | 12,830–12,895 | 98.3%–98.5% | 4.0% |
| `n100_hops1_reachable` | 100 | 1 | reachable | 180–250 | 124–162 | 733–1,126 | 17.8%–23.3% | 9.7%–14.8% |
| `n100_hops1_seeds` | 100 | 1 | seeds | 156–188 | 100 | 609–820 | 15.4%–19.2% | 4.0% |
| `n100_hops2_reachable` | 100 | 2 | reachable | 449–693 | 131–180 | 2,536–3,978 | 43.7%–50.1% | 14.5%–20.9% |
| `n100_hops2_seeds` | 100 | 2 | seeds | 418–630 | 100 | 2,367–3,666 | 43.1%–50.2% | 4.0% |
| `n100_hops_unlimited_reachable` | 100 | unlimited | reachable | 2,204–2,283 | 134–186 | 13,427–13,878 | 91.1%–93.6% | 15.7%–22.9% |
| `n100_hops_unlimited_seeds` | 100 | unlimited | seeds | 2,170–2,207 | 100 | 13,242–13,482 | 92.3%–94.2% | 4.0% |
| `n250_hops1_reachable` | 250 | 1 | reachable | 440–500 | 310–341 | 1,960–2,282 | 19.5%–23.2% | 10.3%–13.6% |
| `n250_hops1_seeds` | 250 | 1 | seeds | 380–416 | 250 | 1,602–1,805 | 16.8%–19.1% | 4.0% |
| `n250_hops2_reachable` | 250 | 2 | reachable | 968–1,191 | 336–361 | 5,225–6,843 | 47.0%–51.3% | 13.7%–17.9% |
| `n250_hops2_seeds` | 250 | 2 | seeds | 882–1,090 | 250 | 4,713–6,293 | 46.9%–51.7% | 4.0% |
| `n250_hops_unlimited_reachable` | 250 | unlimited | reachable | 2,495–2,549 | 341–366 | 14,805–15,080 | 84.3%–85.2% | 14.7%–19.4% |
| `n250_hops_unlimited_seeds` | 250 | unlimited | seeds | 2,404–2,433 | 250 | 14,262–14,455 | 85.5%–86.5% | 4.0% |
