# City English-label sample variants

Pool is `ont_16_city.nt` with non-English `rdfs:label` triples removed.
Each variant is 4 splits, overlap 0.04, seed 42, forward walk from `dbo:City`.
Ranges are the minimum and maximum across the four splits.
Overlap is the shared-entity count divided by the smaller split.

Pool: 299,572 triples kept (55,287 English labels, 1,127,659 labels dropped, 1,427,231 triples in the source).

Classes: 6. Predicates: 22.

| Variant | Seeds | Hops | Scope | Entities | City | Triples | Entity overlap | City overlap |
| --- | ---: | --- | --- | --- | --- | --- | --- | --- |
| `n25_hops_1_reachable` | 25 | 1 | reachable | 39–43 | 25 | 376–406 | 12.8%–15.4% | 4.0% |
| `n25_hops_1_seeds` | 25 | 1 | seeds | 39–43 | 25 | 376–406 | 12.8%–15.4% | 4.0% |
| `n25_hops_2_reachable` | 25 | 2 | reachable | 137–168 | 41–45 | 1,096–1,257 | 25.7%–48.2% | 14.6%–17.1% |
| `n25_hops_2_seeds` | 25 | 2 | seeds | 121–148 | 25 | 904–995 | 25.0%–49.6% | 4.0% |
| `n25_hops_unlimited_reachable` | 25 | unlimited | reachable | 1,898–1,900 | 308–310 | 14,779–14,823 | 98.6%–98.7% | 92.2% |
| `n25_hops_unlimited_seeds` | 25 | unlimited | seeds | 1,615–1,617 | 25 | 11,644–11,677 | 98.5% | 4.0% |
| `n100_hops_1_reachable` | 100 | 1 | reachable | 132–147 | 100–102 | 1,344–1,408 | 13.6%–18.1% | 4.0%–4.0% |
| `n100_hops_1_seeds` | 100 | 1 | seeds | 132–147 | 100 | 1,338–1,408 | 13.6%–18.2% | 4.0% |
| `n100_hops_2_reachable` | 100 | 2 | reachable | 293–402 | 134–149 | 2,614–3,288 | 38.9%–47.0% | 14.2%–19.6% |
| `n100_hops_2_seeds` | 100 | 2 | seeds | 259–353 | 100 | 2,161–2,705 | 37.5%–47.1% | 4.0% |
| `n100_hops_unlimited_reachable` | 100 | unlimited | reachable | 1,973–1,984 | 382–389 | 15,501–15,634 | 94.9%–95.1% | 74.9%–75.1% |
| `n100_hops_unlimited_seeds` | 100 | unlimited | seeds | 1,691–1,697 | 100 | 12,369–12,489 | 94.1%–94.2% | 4.0% |
| `n250_hops_1_reachable` | 250 | 1 | reachable | 323–330 | 251–254 | 3,139–3,192 | 13.3%–16.5% | 4.0%–4.0% |
| `n250_hops_1_seeds` | 250 | 1 | seeds | 319–329 | 250 | 3,132–3,166 | 13.5%–16.6% | 4.0% |
| `n250_hops_2_reachable` | 250 | 2 | reachable | 663–802 | 325–337 | 5,808–6,606 | 36.3%–46.2% | 14.2%–18.1% |
| `n250_hops_2_seeds` | 250 | 2 | seeds | 587–715 | 250 | 4,921–5,633 | 35.0%–43.8% | 4.0% |
| `n250_hops_unlimited_reachable` | 250 | unlimited | reachable | 2,134–2,143 | 532–542 | 17,103–17,242 | 88.1%–88.6% | 55.0%–55.3% |
| `n250_hops_unlimited_seeds` | 250 | unlimited | seeds | 1,851–1,853 | 250 | 13,976–14,020 | 86.3%–86.8% | 4.0% |
