from pathlib import Path

import pytest
from click.testing import CliRunner

from pyodibel.cli.main import cli
from pyodibel.datasets.mp_mf.eval_gold import subtract_seed_entities, write_no_seed_entities

HEADER = "dataset\tentity_id\tentity_label\tentity_type"
R = "http://kg.org/resource/"
O = "http://kg.org/ontology/"


def _write(root: Path, split: int, rows: list[str]) -> None:
    meta = root / f"split_{split}" / "kg" / "reference" / "meta"
    meta.mkdir(parents=True)
    (meta / "verified_entities.csv").write_text("\n".join([HEADER, *rows]) + "\n", encoding="utf-8")


@pytest.fixture
def bench(tmp_path: Path) -> Path:
    root = tmp_path / "film_100"
    seed = [f"dataset\t{R}a\tAlice\t{O}Person", f"dataset\t{R}b\tBob\t{O}Person"]
    _write(root, 0, seed)
    # b keeps its row, a reappears with another label, c and d are new.
    _write(root, 1, [f"dataset\t{R}d\tDune\t{O}Film", seed[1], f"dataset\t{R}a\tAlice B.\t{O}Person", f"dataset\t{R}c\tCarol\t{O}Person"])
    _write(root, 2, [*seed, f"dataset\t{R}c\tCarol\t{O}Person"])
    return root


def test_whole_row_difference_sorted_with_header(bench: Path):
    meta = lambda s: bench / f"split_{s}" / "kg" / "reference" / "meta" / "verified_entities.csv"
    text = subtract_seed_entities(meta(1), meta(0))
    assert text.splitlines() == [
        HEADER,
        f"dataset\t{R}a\tAlice B.\t{O}Person",
        f"dataset\t{R}c\tCarol\t{O}Person",
        f"dataset\t{R}d\tDune\t{O}Film",
    ]


def test_writes_every_split_after_zero_and_never_overwrites(bench: Path, tmp_path: Path):
    out = tmp_path / "gold"
    written = write_no_seed_entities(bench, out)
    rel = [p.relative_to(out).as_posix() for p in written]
    assert rel == [
        "split_1/kg/reference/meta/verified_entities_no_seed.csv",
        "split_2/kg/reference/meta/verified_entities_no_seed.csv",
    ]
    assert written[1].read_text().splitlines() == [HEADER, f"dataset\t{R}c\tCarol\t{O}Person"]
    with pytest.raises(FileExistsError):
        write_no_seed_entities(bench, out)


def test_rejects_unexpected_header(bench: Path, tmp_path: Path):
    meta = bench / "split_2" / "kg" / "reference" / "meta" / "verified_entities.csv"
    meta.write_text("id\tlabel\n", encoding="utf-8")
    with pytest.raises(ValueError):
        write_no_seed_entities(bench, tmp_path / "gold")


def test_cli(bench: Path, tmp_path: Path):
    result = CliRunner().invoke(cli, ["data", "no-seed-entities", str(bench), "--output", str(tmp_path / "gold")])
    assert result.exit_code == 0, result.output
    assert result.output.count("verified_entities_no_seed.csv") == 2
