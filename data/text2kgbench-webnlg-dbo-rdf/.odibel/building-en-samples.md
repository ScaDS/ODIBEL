# Building English-label sample variants

Pool is `ont_4_building.nt` with non-English `rdfs:label` triples removed.
Each variant is 4 splits, overlap 0.04, seed 42, forward walk from `dbo:Building`.
Ranges are the minimum and maximum across the four splits.
Overlap is the shared-entity count divided by the smaller split.

Pool: 1,402,781 triples kept (420,730 English labels, 2,709,889 labels dropped, 4,112,670 triples in the source).

Classes: 10. Predicates: 33.

| Variant | Seeds | Hops | Scope | Entities | Building | Triples | Entity overlap | Building overlap |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- |
| `n25_hops_1_reachable` | 25 | 1 | reachable | 59–73 | 25 | 283–359 | 8.5%–12.9% | 4.0% |
| `n25_hops_1_seeds` | 25 | 1 | seeds | 59–73 | 25 | 283–359 | 8.5%–12.9% | 4.0% |
| `n25_hops_2_reachable` | 25 | 2 | reachable | 140–203 | 26–34 | 674–1,032 | 24.3%–39.6% | 3.4%–3.8% |
| `n25_hops_2_seeds` | 25 | 2 | seeds | 137–194 | 25 | 653–993 | 24.8%–40.4% | 4.0% |
| `n25_hops_unlimited_reachable` | 25 | unlimited | reachable | 2,314–2,928 | 49–158 | 14,275–17,647 | 94.6%–97.5% | 38.8%–73.2% |
| `n25_hops_unlimited_seeds` | 25 | unlimited | seeds | 2,290–2,795 | 25 | 14,079–16,357 | 95.0%–97.5% | 4.0% |
| `n100_hops_1_reachable` | 100 | 1 | reachable | 232–246 | 100–103 | 1,108–1,145 | 9.1%–12.5% | 4.0%–4.0% |
| `n100_hops_1_seeds` | 100 | 1 | seeds | 232–245 | 100 | 1,108–1,145 | 9.1%–12.6% | 4.0% |
| `n100_hops_2_reachable` | 100 | 2 | reachable | 476–523 | 112–132 | 2,539–2,766 | 22.3%–31.9% | 3.3%–13.0% |
| `n100_hops_2_seeds` | 100 | 2 | seeds | 463–491 | 100 | 2,400–2,509 | 22.8%–33.5% | 4.0% |
| `n100_hops_unlimited_reachable` | 100 | unlimited | reachable | 2,938–3,197 | 196–251 | 17,500–18,991 | 88.4%–90.8% | 38.3%–52.4% |
| `n100_hops_unlimited_seeds` | 100 | unlimited | seeds | 2,842–3,046 | 100 | 16,643–17,558 | 88.9%–91.0% | 4.0% |
| `n250_hops_1_reachable` | 250 | 1 | reachable | 546–585 | 251–254 | 2,484–2,732 | 11.2%–13.1% | 4.0%–4.0% |
| `n250_hops_1_seeds` | 250 | 1 | seeds | 543–584 | 250 | 2,464–2,727 | 11.2%–13.1% | 4.0% |
| `n250_hops_2_reachable` | 250 | 2 | reachable | 1,057–1,077 | 281–314 | 5,559–5,632 | 27.7%–29.1% | 3.5%–8.9% |
| `n250_hops_2_seeds` | 250 | 2 | seeds | 1,013–1,042 | 250 | 5,141–5,327 | 27.8%–29.8% | 4.0% |
| `n250_hops_unlimited_reachable` | 250 | unlimited | reachable | 3,612–3,700 | 417–436 | 20,981–21,417 | 78.2%–81.1% | 30.0%–34.0% |
| `n250_hops_unlimited_seeds` | 250 | unlimited | seeds | 3,445–3,517 | 250 | 19,402–19,704 | 78.8%–81.3% | 4.0% |
