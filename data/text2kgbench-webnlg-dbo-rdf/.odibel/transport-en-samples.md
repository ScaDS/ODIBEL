# MeanOfTransportation English-label sample variants

Pool is `ont_11_meanoftransportation.nt` with non-English `rdfs:label` triples removed.
Each variant is 4 splits, overlap 0.04, seed 42, forward walk from `dbo:MeanOfTransportation`.
Ranges are the minimum and maximum across the four splits.
Overlap is the shared-entity count divided by the smaller split.

Pool: 810,315 triples kept (160,698 English labels, 934,178 labels dropped, 1,744,493 triples in the source).

Classes: 10. Predicates: 60.

| Variant | Seeds | Hops | Scope | Entities | MeanOfTransportation | Triples | Entity overlap | MeanOfTransportation overlap |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- |
| `n25_hops_1_reachable` | 25 | 1 | reachable | 64–90 | 30–37 | 383–546 | 3.9%–8.7% | 3.0%–5.6% |
| `n25_hops_1_seeds` | 25 | 1 | seeds | 59–78 | 25 | 334–438 | 3.0%–9.8% | 4.0% |
| `n25_hops_2_reachable` | 25 | 2 | reachable | 153–234 | 34–48 | 949–1,473 | 13.8%–20.0% | 2.6%–7.0% |
| `n25_hops_2_seeds` | 25 | 2 | seeds | 144–211 | 25 | 826–1,240 | 14.1%–21.6% | 4.0% |
| `n25_hops_unlimited_reachable` | 25 | unlimited | reachable | 4,510–4,951 | 165–242 | 30,888–34,216 | 95.7%–98.0% | 59.4%–73.3% |
| `n25_hops_unlimited_seeds` | 25 | unlimited | seeds | 4,370–4,734 | 25 | 29,071–31,333 | 96.6%–98.4% | 4.0% |
| `n100_hops_1_reachable` | 100 | 1 | reachable | 262–313 | 121–147 | 1,586–2,041 | 10.3%–16.8% | 3.3%–6.5% |
| `n100_hops_1_seeds` | 100 | 1 | seeds | 234–266 | 100 | 1,382–1,580 | 10.8%–18.8% | 4.0% |
| `n100_hops_2_reachable` | 100 | 2 | reachable | 575–743 | 141–182 | 3,719–5,006 | 22.8%–33.2% | 3.5%–9.2% |
| `n100_hops_2_seeds` | 100 | 2 | seeds | 521–661 | 100 | 3,228–4,079 | 23.8%–36.5% | 4.0% |
| `n100_hops_unlimited_reachable` | 100 | unlimited | reachable | 5,131–5,504 | 311–464 | 35,443–38,469 | 88.7%–92.1% | 42.9%–54.3% |
| `n100_hops_unlimited_seeds` | 100 | unlimited | seeds | 4,873–5,140 | 100 | 32,392–33,842 | 90.5%–93.8% | 4.0% |
| `n250_hops_1_reachable` | 250 | 1 | reachable | 598–700 | 294–332 | 3,931–4,649 | 14.9%–17.7% | 4.4%–7.1% |
| `n250_hops_1_seeds` | 250 | 1 | seeds | 554–620 | 250 | 3,496–3,850 | 15.5%–17.5% | 4.0% |
| `n250_hops_2_reachable` | 250 | 2 | reachable | 1,285–1,513 | 330–399 | 8,653–10,371 | 34.3%–38.3% | 4.5%–9.3% |
| `n250_hops_2_seeds` | 250 | 2 | seeds | 1,205–1,370 | 250 | 7,737–8,767 | 35.7%–40.2% | 4.0% |
| `n250_hops_unlimited_reachable` | 250 | unlimited | reachable | 5,916–6,386 | 686–820 | 41,729–45,300 | 82.1%–87.5% | 33.4%–44.3% |
| `n250_hops_unlimited_seeds` | 250 | unlimited | seeds | 5,480–5,816 | 250 | 36,274–38,327 | 86.1%–89.3% | 4.0% |
