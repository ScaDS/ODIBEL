
# A multi source benchmark dataset for a movie KG

Inputs are registered as `data/moviekg-generation-inputs` (`pyodibel data verify`). `generate.py` reads that snapshot.

```bash
uv run python resources/movie-multi-source-kg/generate.py \
  --select small \
  --output tmp/moviekg/film_100 \
  --compare data/moviekg-v1.2.0/film_100
```

That rebuilds the four split indexes and the text sources from `data/moviekg-generation-inputs` and compares them to a local Zenodo 1.2.0 extract. The extract is only read, and `data/moviekg-v1.2.0` is gitignored. Reference, seed, RDF and JSON use `pyodibel.operations.rdf` and `kgcore.api.ontology.OntologyUtil` (a dependency on Python 3.12).

`compare_release.py` repeats that text check for every size and compares the published `film_100` graphs (counts, triple-set equality, entity hashes). Operator notes: `docs/moviekg.md`. Reproduction results: `docs/moviekg-reproduction.md`.

# Sources

* JSON
  origin


# Conf

The conf file defines all properties and how they should be mapped, maybe as a group?





# Steps

Derive DBpedia

Derive Wikidata

# Version 1 

# Version 2

# Backlog

- Overlap as parameter
- [x] Ontology!
  - how to: title, name, label
  - issue is name can not be domain of all three
- MatchCluster impl and tests (benchutils)
  - write a test for
    - [x] insert
    - [x] get
    - [x] isMatch
    - [x] getMatchToNs
- load.py with /home/marvin/project/data/acquisiton/final_dbp_1k.txt
- get the dbpedia uris with not match to wikidata as matches are only 954


    # split -l 200 --numeric-suffixes=1 --suffix-length=1 --additional-suffix=.txt ../final_dbp_1k.txt split
