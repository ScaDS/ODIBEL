"""Evaluation gold derived from a multipart multi-source (KGI-Bench) bundle.

``verified_entities_no_seed.csv`` lists the verified entities of
``split_<n>/kg/reference`` that are not already in the split-0 seed, so
entity metrics count only what an integration stage adds. KGI-Bench's movie
preset reads it from ``split_<n>/kg/reference/meta/``.

The recipe is a whole-row set difference: a row is dropped only if the
identical row (dataset, entity_id, entity_label, entity_type) is in the split-0
reference list. An entity whose label or type differs from its split-0 row is
kept. The header comes first and the remaining rows are sorted by code point,
which reproduces the files used for the published KGI-Bench-Movie results.
"""

from __future__ import annotations

from pathlib import Path

from pyodibel.datasets.mp_mf.multipart_multisource import EXPECTED_HEADERS

VERIFIED_ENTITIES = "verified_entities.csv"
NO_SEED_ENTITIES = "verified_entities_no_seed.csv"
_EXPECTED_HEADER = "\t".join(EXPECTED_HEADERS[VERIFIED_ENTITIES])


def _read_rows(path: Path) -> tuple[str, list[str]]:
    lines = path.read_text(encoding="utf-8").splitlines()
    if not lines:
        raise ValueError(f"empty verified entities file: {path}")
    if lines[0] != _EXPECTED_HEADER:
        raise ValueError(f"unexpected header in {path}: {lines[0]!r}")
    return lines[0], [line for line in lines[1:] if line]


def subtract_seed_entities(entities: Path, seed_entities: Path) -> str:
    """Return the CSV text of ``entities`` without the rows found in ``seed_entities``."""
    header, rows = _read_rows(Path(entities))
    _, seed_rows = _read_rows(Path(seed_entities))
    kept = sorted(set(rows) - set(seed_rows))
    return "\n".join([header, *kept]) + "\n"


def _reference_meta(root: Path, split: int) -> Path:
    return root / f"split_{split}" / "kg" / "reference" / "meta"


def write_no_seed_entities(bench_dir: Path, output_dir: Path) -> list[Path]:
    """Write ``verified_entities_no_seed.csv`` for every split after split 0.

    ``bench_dir`` is a bundle such as ``film_100``. Files are written under
    ``output_dir`` with the same relative layout. Existing files are never
    replaced, so the published bundle cannot be overwritten in place.
    """
    bench_dir, output_dir = Path(bench_dir), Path(output_dir)
    seed = _reference_meta(bench_dir, 0) / VERIFIED_ENTITIES
    if not seed.is_file():
        raise FileNotFoundError(f"split-0 verified entities not found: {seed}")

    splits = sorted(
        int(p.name.split("_", 1)[1])
        for p in bench_dir.glob("split_*")
        if p.is_dir() and p.name.split("_", 1)[1].isdigit()
    )
    plan = []
    for split in splits:
        if split == 0:
            continue
        source = _reference_meta(bench_dir, split) / VERIFIED_ENTITIES
        if not source.is_file():
            raise FileNotFoundError(f"verified entities not found: {source}")
        target = _reference_meta(output_dir, split) / NO_SEED_ENTITIES
        if target.exists():
            raise FileExistsError(f"refusing to overwrite {target}")
        plan.append((source, target))

    written = []
    for source, target in plan:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(subtract_seed_entities(source, seed), encoding="utf-8")
        written.append(target)
    return written
