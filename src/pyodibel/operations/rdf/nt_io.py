"""N-Triples loading and writing for in-memory RDF processing."""

from __future__ import annotations

import bz2
import gzip
import io
import os
import shutil
import subprocess
from pathlib import Path
from typing import Iterator, Literal

Triple = tuple[str, str, str, bool]
NtParser = Literal["stream", "rdflib"]


def _is_spark_metadata(name: str) -> bool:
    return name.startswith("_") or name.startswith(".")


def nt_input_paths(path: str | os.PathLike[str]) -> list[Path]:
    """Resolve a file or Spark ``write.text`` directory to concrete NT files."""
    path_obj = Path(path)
    if path_obj.is_file():
        return [path_obj]
    if not path_obj.is_dir():
        raise FileNotFoundError(f"NT input not found: {path_obj}")

    parts = sorted(
        child
        for child in path_obj.iterdir()
        if child.is_file() and not _is_spark_metadata(child.name)
    )
    if not parts:
        raise FileNotFoundError(f"no NT part files in directory: {path_obj}")
    return parts


class _Lbzip2Text:
    """Decompress a .bz2 file with ``lbzip2`` and expose the text as a context manager."""

    def __init__(self, path: str) -> None:
        self._proc = subprocess.Popen(
            ["lbzip2", "-dc", "-n", "8", path],
            stdout=subprocess.PIPE,
        )
        if self._proc.stdout is None:
            raise RuntimeError(f"lbzip2 produced no stdout for {path}")
        self._text = io.TextIOWrapper(self._proc.stdout, encoding="utf-8", errors="replace")

    def __enter__(self) -> io.TextIOWrapper:
        return self._text

    def __exit__(self, *exc: object) -> None:
        self._text.close()
        if self._proc.poll() is None:
            self._proc.kill()
        self._proc.wait()


def open_nt_text(path: str | os.PathLike[str]):
    """Open one NT file as text.

    ``.bz2`` input is decompressed with ``lbzip2`` when that program is installed,
    and with the Python ``bz2`` module otherwise.
    """
    path_str = os.fspath(path)
    if path_str.endswith(".bz2"):
        if shutil.which("lbzip2"):
            return _Lbzip2Text(path_str)
        return bz2.open(path_str, "rt", encoding="utf-8")
    if path_str.endswith(".gz"):
        return gzip.open(path_str, "rt", encoding="utf-8")
    return open(path_str, "r", encoding="utf-8")


def iter_nt_file_lines(path: str | os.PathLike[str]) -> Iterator[str]:
    """Stream lines from an NT file or a Spark part directory."""
    for part in nt_input_paths(path):
        with open_nt_text(part) as handle:
            yield from handle


def parse_nt_line(line: str) -> Triple | None:
    line = line.strip()
    if not line or line.startswith("#"):
        return None
    if not line.endswith("."):
        return None

    parts = line.split(None, 2)
    if len(parts) < 3:
        return None

    subject, predicate, remainder = parts
    obj = remainder.rstrip()
    if obj.endswith("."):
        obj = obj[:-1].rstrip()
    if not obj:
        return None

    return subject, predicate, obj, obj.startswith('"')


def load_nt_stream(path: str | os.PathLike[str]) -> list[Triple]:
    triples: list[Triple] = []
    for part in nt_input_paths(path):
        with open_nt_text(part) as handle:
            for line in handle:
                triple = parse_nt_line(line)
                if triple is not None:
                    triples.append(triple)
    return triples


def _term_as_nt(term) -> str:
    from rdflib.term import BNode, Literal

    if isinstance(term, Literal):
        return term.n3()
    if isinstance(term, BNode):
        return f"_:{term}"
    return f"<{term}>"


def load_nt_rdflib(path: str | os.PathLike[str]) -> list[Triple]:
    from rdflib import Graph
    from rdflib.term import Literal

    graph = Graph()
    for part in nt_input_paths(path):
        graph.parse(os.fspath(part), format="nt")
    triples: list[Triple] = []
    for subject, predicate, obj in graph:
        triples.append(
            (
                _term_as_nt(subject),
                _term_as_nt(predicate),
                _term_as_nt(obj),
                isinstance(obj, Literal),
            )
        )
    return triples


def load_nt(path: str | os.PathLike[str], *, parser: NtParser = "stream") -> list[Triple]:
    if parser == "stream":
        return load_nt_stream(path)
    if parser == "rdflib":
        return load_nt_rdflib(path)
    raise ValueError(f"Unknown NT parser: {parser}")


def iter_nt_lines(triples: Iterator[Triple]) -> Iterator[str]:
    for subject, predicate, obj, _ in triples:
        yield f"{subject} {predicate} {obj} .\n"


def write_nt(triples: list[Triple], path: str | os.PathLike[str]) -> None:
    path_obj = Path(path)
    if path_obj.exists():
        raise ValueError(f"output path already exists: {path}")

    path_obj.parent.mkdir(parents=True, exist_ok=True)
    with open(path_obj, "w", encoding="utf-8") as handle:
        handle.writelines(iter_nt_lines(iter(triples)))
