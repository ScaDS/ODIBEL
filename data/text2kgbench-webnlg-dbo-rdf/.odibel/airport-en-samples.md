# Airport English-label sample variants

Pool is `ont_3_airport.nt` with non-English `rdfs:label` triples removed.
Each variant is 4 splits, overlap 0.04, seed 42, forward walk from `dbo:Airport`.
Ranges are the minimum and maximum across the four splits.
Overlap is the shared-entity count divided by the smaller split.

Pool: 253,746 triples kept (66,547 English labels, 996,911 labels dropped, 1,250,657 triples in the source).

Classes: 5. Predicates: 22.

| Variant | Seeds | Hops | Scope | Entities | Airport | Triples | Entity overlap | Airport overlap |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- |
| `n25_hops_1_reachable` | 25 | 1 | reachable | 68–77 | 25 | 408–463 | 6.9%–11.8% | 4.0% |
| `n25_hops_1_seeds` | 25 | 1 | seeds | 68–77 | 25 | 408–463 | 6.9%–11.8% | 4.0% |
| `n25_hops_2_reachable` | 25 | 2 | reachable | 157–191 | 25 | 1,010–1,221 | 20.4%–33.5% | 4.0% |
| `n25_hops_2_seeds` | 25 | 2 | seeds | 157–191 | 25 | 1,010–1,221 | 20.4%–33.5% | 4.0% |
| `n25_hops_unlimited_reachable` | 25 | unlimited | reachable | 1,298–1,329 | 25 | 9,224–9,425 | 94.7%–96.0% | 4.0% |
| `n25_hops_unlimited_seeds` | 25 | unlimited | seeds | 1,298–1,329 | 25 | 9,224–9,425 | 94.7%–96.0% | 4.0% |
| `n100_hops_1_reachable` | 100 | 1 | reachable | 255–275 | 100 | 1,542–1,683 | 10.2%–12.4% | 4.0% |
| `n100_hops_1_seeds` | 100 | 1 | seeds | 255–275 | 100 | 1,542–1,683 | 10.2%–12.4% | 4.0% |
| `n100_hops_2_reachable` | 100 | 2 | reachable | 461–537 | 100 | 3,028–3,525 | 30.7%–34.9% | 4.0% |
| `n100_hops_2_seeds` | 100 | 2 | seeds | 461–537 | 100 | 3,028–3,525 | 30.7%–34.9% | 4.0% |
| `n100_hops_unlimited_reachable` | 100 | unlimited | reachable | 1,484–1,518 | 100 | 10,388–10,597 | 83.7%–85.4% | 4.0% |
| `n100_hops_unlimited_seeds` | 100 | unlimited | seeds | 1,484–1,518 | 100 | 10,388–10,597 | 83.7%–85.4% | 4.0% |
| `n250_hops_1_reachable` | 250 | 1 | reachable | 620–668 | 250–251 | 3,768–4,103 | 10.6%–12.8% | 4.0%–4.0% |
| `n250_hops_1_seeds` | 250 | 1 | seeds | 620–667 | 250 | 3,768–4,095 | 10.6%–12.8% | 4.0% |
| `n250_hops_2_reachable` | 250 | 2 | reachable | 1,035–1,102 | 250–251 | 6,703–7,100 | 29.6%–33.1% | 4.0%–4.0% |
| `n250_hops_2_seeds` | 250 | 2 | seeds | 1,035–1,101 | 250 | 6,703–7,091 | 29.6%–33.1% | 4.0% |
| `n250_hops_unlimited_reachable` | 250 | unlimited | reachable | 1,858–1,934 | 250–251 | 12,701–13,225 | 67.1%–69.8% | 4.0%–4.0% |
| `n250_hops_unlimited_seeds` | 250 | unlimited | seeds | 1,858–1,933 | 250 | 12,701–13,215 | 67.1%–69.8% | 4.0% |
