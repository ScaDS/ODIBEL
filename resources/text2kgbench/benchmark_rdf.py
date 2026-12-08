#!/usr/bin/env python3
"""
Build the DBpedia-vocabulary RDF graph named by the Text2KGBench sentences.

The DBpedia-WebNLG track stores triples in ``train/`` and in ``ground_truth/``.
``test/`` repeats the ground-truth sentences without triples. There is no
validation split on this track. The Wikidata-TekGen track is not read.

Each relation is mapped to ``dbo:`` by the same name rule as
``align_ontologies.py``. Subjects and non-literal objects are resolved to
``dbr:`` IRIs that occur in a local DBpedia N-Triples dump: exact local name
first, then a unique English ``rdfs:label``. Nothing is looked up remotely.

The resolved triples are written under ``acquisition/text2kgbench/triples/``,
one N-Triples file per ontology. That path is the Text2KGBench source.
``acquisition/dbpedia-abstracts/text/`` is reserved for a second source, English
abstracts of the same subjects, and this script does not write it.

Usage:
    uv run resources/text2kgbench/benchmark_rdf.py \
        data/text2kgbench-v1 \
        data/dbpedia-ontology-2022.12.05 \
        data/dbpedia-2022.12.01-selected/selected.nt.bz2 \
        data/text2kgbench-webnlg-dbo-rdf
"""

from __future__ import annotations

import argparse
import io
import json
import re
import shutil
import subprocess
import sys
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from pyodibel.datasets.manifest import (
    META_DIR,
    STATS_FILE,
    DatasetManifest,
    dataset_digest,
    read_checksums,
    sha256_file,
    write_checksums,
)

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from resources.text2kgbench.align_ontologies import dbo_terms  # noqa: E402

# One directory per acquired source. ``dbpedia-abstracts/text/`` is reserved and not written here.
ACQUISITION_DIR = Path("acquisition/text2kgbench")
TRIPLES_DIR = ACQUISITION_DIR / "triples"

DBR = "http://dbpedia.org/resource/"
DBO = "http://dbpedia.org/ontology/"
XSD = "http://www.w3.org/2001/XMLSchema#"
LABEL_PRED = "<http://www.w3.org/2000/01/rdf-schema#label>"
WEB_NLG = Path("release/dbpedia_webnlg")
ONTOLOGY_DIR = WEB_NLG / "ontologies"
# Ranges whose objects are values, not DBpedia resources.
LITERAL_RANGES = frozenset({"number", "Date", "Year", "date"})

_QUOTED = re.compile(r'^"((?:[^"\\]|\\.)*)"(?:\(([^)]*)\))?$')
_NUMBER = re.compile(r"^[+\-\u2212]?\d+(?:\.\d+)?$")
_NUMBER_UNIT = re.compile(r"^([+\-\u2212]?\d+(?:\.\d+)?)\s*\(([^)]*)\)$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@dataclass(frozen=True)
class Relation:
    label: str
    range: str
    predicates: tuple[str, ...]


@dataclass(frozen=True)
class Record:
    sentence_id: str
    split: str
    ontology: str
    sent: str
    sub: str
    rel: str
    obj: str


@dataclass
class EntityIndex:
    """Resources confirmed in the local dump."""

    iris: set[str] = field(default_factory=set)
    # English label -> resource IRIs (capped). Two or more is ambiguous.
    labels: dict[str, list[str]] = field(default_factory=dict)


@dataclass(frozen=True)
class Resolved:
    status: str
    reason: str
    subject: str | None
    subject_match: str
    predicates: tuple[str, ...]
    object_term: str | None
    object_kind: str
    object_match: str


def candidate_iri(name: str) -> str:
    """DBpedia resource IRI for a WebNLG local name. Spaces become underscores."""
    return DBR + name.replace(" ", "_")


def label_forms(name: str) -> tuple[str, ...]:
    forms = [name]
    spaced = name.replace("_", " ")
    if spaced not in forms:
        forms.append(spaced)
    return tuple(forms)


def parse_quoted(obj: str) -> tuple[str, str | None] | None:
    """Split a quoted benchmark object into lexical form and optional unit."""
    match = _QUOTED.fullmatch(obj)
    if match is None:
        return None
    lexical = match.group(1).replace(r"\"", '"').replace(r"\\", "\\")
    return lexical, match.group(2)


def object_role(obj: str, rng: str) -> str:
    """``literal`` or ``entity`` for one benchmark object."""
    if (
        parse_quoted(obj) is not None
        or rng in LITERAL_RANGES
        or _NUMBER.match(obj)
        or _NUMBER_UNIT.match(obj)
        or _DATE.match(obj)
    ):
        return "literal"
    return "entity"


def _nt_lexical(lexical: str) -> str:
    escaped = lexical.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    return f'"{escaped}"'


def _typed(lexical: str, datatype: str) -> str:
    return f"{_nt_lexical(lexical)}^^{datatype}"


def literal_term(obj: str) -> str:
    """N-Triples object for a benchmark literal, datatype chosen from its form."""
    parsed = parse_quoted(obj)
    if parsed is not None:
        lexical, unit = parsed
        if unit:
            return _typed(f"{lexical} ({unit})", f"<{XSD}string>")
        if _DATE.match(lexical):
            return _typed(lexical, f"<{XSD}date>")
        if _NUMBER.match(lexical):
            return _number_term(lexical)
        return _typed(lexical, f"<{XSD}string>")

    unit = _NUMBER_UNIT.fullmatch(obj)
    if unit is not None:
        return _typed(obj.strip(), f"<{XSD}string>")
    if _DATE.match(obj):
        return _typed(obj, f"<{XSD}date>")
    if _NUMBER.match(obj):
        return _number_term(obj)
    return _typed(obj, f"<{XSD}string>")


def _number_term(lexical: str) -> str:
    normalized = lexical.replace("\u2212", "-")
    datatype = f"<{XSD}integer>" if _NUMBER.fullmatch(normalized) and "." not in normalized else f"<{XSD}decimal>"
    return _typed(normalized, datatype)


def load_relations(benchmark: Path, dbo_ontology: Path) -> dict[str, dict[str, Relation]]:
    """Map ``ontology id -> relation label -> dbo predicates`` by local name."""
    _, dbo_properties = dbo_terms(dbo_ontology)
    relations: dict[str, dict[str, Relation]] = {}
    sources = sorted((benchmark / ONTOLOGY_DIR).glob("*_ontology.json"), key=lambda p: int(p.name.split("_", 1)[0]))
    if not sources:
        raise FileNotFoundError(f"no ontologies under {benchmark / ONTOLOGY_DIR}")
    for source in sources:
        ontology = json.loads(source.read_text(encoding="utf-8"))
        by_label: dict[str, Relation] = {}
        for relation in ontology["relations"]:
            label = relation["label"]
            predicates = tuple(
                f"{DBO}{part}" for part in label.split("/") if f"{DBO}{part}" in dbo_properties
            )
            by_label[label] = Relation(label=label, range=relation.get("range") or "", predicates=predicates)
        relations[ontology["id"]] = by_label
    return relations


def _ontology_id(filename: str) -> str:
    for suffix in ("_ground_truth.jsonl", "_train.jsonl", "_test.jsonl"):
        if filename.endswith(suffix):
            return filename[: -len(suffix)]
    raise ValueError(f"unrecognised benchmark file: {filename}")


def iter_records(benchmark: Path) -> Iterator[Record]:
    """Yield every triple attached to a sentence.

    ``test`` sentences contribute their ``ground_truth`` triples. The DBpedia
    track has no validation file.
    """
    root = benchmark / WEB_NLG
    splits = (("train", root / "train"), ("test", root / "ground_truth"))
    for split, directory in splits:
        paths = sorted(directory.glob("*.jsonl"))
        if not paths:
            raise FileNotFoundError(f"no jsonl files in {directory}")
        for path in paths:
            ontology = _ontology_id(path.name)
            for line in path.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                row = json.loads(line)
                for triple in row["triples"]:
                    yield Record(
                        sentence_id=row["id"],
                        split=split,
                        ontology=ontology,
                        sent=row.get("sent", ""),
                        sub=triple["sub"],
                        rel=triple["rel"],
                        obj=triple["obj"],
                    )


def _english_label(line: str, predicate_at: int) -> str | None:
    if not line.startswith(LABEL_PRED, predicate_at):
        return None
    cursor = predicate_at + len(LABEL_PRED)
    if cursor >= len(line) or line[cursor] != " " or line[cursor + 1] != '"':
        return None
    chars: list[str] = []
    i = cursor + 2
    while i < len(line):
        char = line[i]
        if char == "\\":
            if i + 1 >= len(line):
                return None
            chars.append(line[i + 1])
            i += 2
            continue
        if char == '"':
            break
        chars.append(char)
        i += 1
    else:
        return None
    rest = line[i + 1 :]
    if rest.startswith("@") and not rest.startswith("@en"):
        return None
    return "".join(chars)


class _DumpStream:
    def __init__(self, path: Path) -> None:
        self._proc: subprocess.Popen[bytes] | None = None
        if path.suffix == ".bz2" and shutil.which("lbzip2"):
            self._proc = subprocess.Popen(
                ["lbzip2", "-dc", "-n", "8", str(path)],
                stdout=subprocess.PIPE,
            )
            assert self._proc.stdout is not None
            self.handle: io.TextIOBase = io.TextIOWrapper(self._proc.stdout, encoding="utf-8")
        elif path.suffix == ".bz2":
            import bz2

            self.handle = io.TextIOWrapper(bz2.open(path, "rb"), encoding="utf-8")
        else:
            self.handle = path.open(encoding="utf-8")

    def close(self) -> None:
        self.handle.close()
        if self._proc is not None and self._proc.poll() is None:
            self._proc.kill()
            self._proc.wait()


def scan_dump(path: Path, iris: set[str], labels: set[str], *, progress: bool = True) -> EntityIndex:
    """One pass over a local N-Triples dump. Keeps only the names we asked about."""
    index = EntityIndex()
    stream = _DumpStream(path)
    try:
        for count, line in enumerate(stream.handle, start=1):
            if progress and count % 20_000_000 == 0:
                print(f"scanned {count:,} triples", file=sys.stderr)
            if not line.startswith("<http://dbpedia.org/resource/"):
                continue
            end = line.find(">")
            if end < 0:
                continue
            iri = line[1:end]
            if iri in iris:
                index.iris.add(iri)
            lexical = _english_label(line, end + 2)
            if lexical is None or lexical not in labels:
                continue
            bucket = index.labels.setdefault(lexical, [])
            if iri not in bucket and len(bucket) < 8:
                bucket.append(iri)
    finally:
        stream.close()
    if progress:
        print(
            f"dump index: {len(index.iris):,} of {len(iris):,} local names, "
            f"{len(index.labels):,} labels",
            file=sys.stderr,
        )
    return index


def resolve_name(name: str, index: EntityIndex) -> tuple[str | None, str]:
    """Return ``(iri, match)``. ``match`` is local_name, label, ambiguous_label, or missing."""
    iri = candidate_iri(name)
    if iri in index.iris:
        return iri, "local_name"
    hits: list[str] = []
    for form in label_forms(name):
        for found in index.labels.get(form, []):
            if found not in hits:
                hits.append(found)
    if len(hits) == 1:
        return hits[0], "label"
    if len(hits) > 1:
        return None, "ambiguous_label"
    return None, "missing"


def resolve_record(record: Record, relations: dict[str, dict[str, Relation]], index: EntityIndex) -> Resolved:
    relation = relations.get(record.ontology, {}).get(record.rel)
    if relation is None or not relation.predicates:
        return Resolved("unresolved", "relation_unmapped", None, "", (), None, "", "")

    subject, subject_match = resolve_name(record.sub, index)
    if subject is None:
        reason = "subject_ambiguous" if subject_match == "ambiguous_label" else "subject_missing"
        return Resolved("unresolved", reason, None, subject_match, relation.predicates, None, "", "")

    role = object_role(record.obj, relation.range)
    if role == "literal":
        return Resolved(
            "resolved",
            "",
            subject,
            subject_match,
            relation.predicates,
            literal_term(record.obj),
            "literal",
            "literal",
        )

    obj_iri, obj_match = resolve_name(record.obj, index)
    if obj_iri is not None:
        return Resolved(
            "resolved",
            "",
            subject,
            subject_match,
            relation.predicates,
            f"<{obj_iri}>",
            "iri",
            obj_match,
        )
    if relation.range == "string":
        return Resolved(
            "resolved",
            "",
            subject,
            subject_match,
            relation.predicates,
            literal_term(record.obj),
            "literal",
            "string_fallback",
        )
    reason = "object_ambiguous" if obj_match == "ambiguous_label" else "object_missing"
    return Resolved("unresolved", reason, subject, subject_match, relation.predicates, None, "", obj_match)


def triples_of(resolved: Resolved) -> list[str]:
    if resolved.status != "resolved" or resolved.subject is None or resolved.object_term is None:
        return []
    return [f"<{resolved.subject}> <{predicate}> {resolved.object_term} ." for predicate in resolved.predicates]


def ontology_sort_key(ontology_id: str) -> int:
    """``ont_13_food`` sorts by the benchmark's ontology number, not lexicographically."""
    return int(ontology_id.split("_", 2)[1])


def write_ontology_graphs(output: Path, graphs: dict[str, set[str]]) -> None:
    """Write one N-Triples file per ontology. ``ont_13_food`` becomes ``ont_13_food.nt``."""
    for ontology in sorted(graphs, key=ontology_sort_key):
        text = "".join(f"{line}\n" for line in sorted(graphs[ontology]))
        (output / f"{ontology}.nt").write_text(text, encoding="utf-8")


def mention_row(record: Record, resolved: Resolved) -> dict[str, object]:
    return {
        "id": record.sentence_id,
        "split": record.split,
        "ontology": record.ontology,
        "sent": record.sent,
        "sub": record.sub,
        "rel": record.rel,
        "obj": record.obj,
        "status": resolved.status,
        "reason": resolved.reason,
        "subject": resolved.subject,
        "subject_match": resolved.subject_match,
        "predicates": list(resolved.predicates),
        "object": resolved.object_term,
        "object_kind": resolved.object_kind,
        "object_match": resolved.object_match,
    }


def _git_state(path: Path) -> tuple[str, bool]:
    def run(*args: str) -> str:
        return subprocess.run(["git", "-C", str(path), *args], capture_output=True, text=True).stdout.strip()

    commit = run("rev-parse", "HEAD") or "unknown"
    dirty = bool(run("status", "--porcelain", "--", "."))
    return commit, dirty


def _parent_file_sha(dataset: Path, filename: str) -> str:
    checksums = read_checksums(dataset)
    if filename not in checksums:
        raise KeyError(f"{dataset} files.sha256 has no {filename}")
    return checksums[filename]


def build(
    benchmark: Path,
    dbo_ontology: Path,
    dump: Path,
    output: Path,
) -> dict[str, object]:
    if output.exists():
        raise FileExistsError(f"output exists: {output}")
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")
    benchmark_manifest = DatasetManifest.load(benchmark)
    dbo_manifest = DatasetManifest.load(dbo_ontology.parent if dbo_ontology.is_file() else dbo_ontology)
    dbo_file = dbo_ontology if dbo_ontology.is_file() else dbo_ontology / "dbo-snapshots.ttl"
    dump_dataset = DatasetManifest.load(_dataset_root(dump))

    relations = load_relations(benchmark, dbo_file)
    records = list(iter_records(benchmark))
    iris: set[str] = set()
    labels: set[str] = set()
    prepared: list[tuple[Record, str]] = []
    for record in records:
        relation = relations.get(record.ontology, {}).get(record.rel)
        rng = relation.range if relation else ""
        prepared.append((record, rng))
        iris.add(candidate_iri(record.sub))
        labels.update(label_forms(record.sub))
        if relation and object_role(record.obj, rng) == "entity":
            iris.add(candidate_iri(record.obj))
            labels.update(label_forms(record.obj))

    index = scan_dump(dump, iris, labels)
    graphs: dict[str, set[str]] = {ontology: set() for ontology in relations}
    mentions: list[dict[str, object]] = []
    reasons: Counter[str] = Counter()
    subject_match: Counter[str] = Counter()
    object_match: Counter[str] = Counter()
    splits: Counter[str] = Counter()
    label_samples: list[dict[str, str]] = []
    unmapped: Counter[str] = Counter()

    for record, _rng in prepared:
        resolved = resolve_record(record, relations, index)
        row = mention_row(record, resolved)
        mentions.append(row)
        splits[record.split] += 1
        if resolved.status == "resolved":
            graphs[record.ontology].update(triples_of(resolved))
            subject_match[resolved.subject_match] += 1
            object_match[resolved.object_match] += 1
            if resolved.subject_match == "label" or resolved.object_match == "label":
                if len(label_samples) < 40:
                    label_samples.append(
                        {
                            "sub": record.sub,
                            "subject": resolved.subject or "",
                            "obj": record.obj,
                            "object_match": resolved.object_match,
                        }
                    )
        else:
            reasons[resolved.reason] += 1
            if resolved.reason == "relation_unmapped":
                unmapped[f"{record.ontology}:{record.rel}"] += 1

    output.mkdir(parents=True)
    triples_dir = output / TRIPLES_DIR
    triples_dir.mkdir(parents=True)
    write_ontology_graphs(triples_dir, graphs)
    source_dir = output / ACQUISITION_DIR
    _write_jsonl(source_dir / "mentions.jsonl", mentions)
    _write_jsonl(source_dir / "unresolved.jsonl", [row for row in mentions if row["status"] != "resolved"])

    stats: dict[str, object] = {
        "triples_in": len(records),
        "splits": dict(splits),
        "unique_triples": sum(len(lines) for lines in graphs.values()),
        "triples_by_ontology": {
            ontology: len(graphs[ontology]) for ontology in sorted(graphs, key=ontology_sort_key)
        },
        "resolved_mentions": sum(1 for row in mentions if row["status"] == "resolved"),
        "unresolved_mentions": sum(reasons.values()),
        "by_reason": dict(reasons),
        "subject_match": dict(subject_match),
        "object_match": dict(object_match),
        "unmapped_relations": unmapped.most_common(),
        "label_match_samples": label_samples,
        "validation_split": None,
    }
    write_checksums(output)
    (output / META_DIR / STATS_FILE).write_text(json.dumps(stats, indent=2) + "\n", encoding="utf-8")

    commit, dirty = _git_state(Path(__file__).parent)
    DatasetManifest(
        output,
        {
            "odibel": "0.1",
            "id": output.name,
            "title": "Text2KGBench WebNLG acquisition input for KGI-bench generation",
            "status": "draft",
            "kind": "generation-inputs",
            "license": "CC-BY-SA-4.0",
            "created_at": started,
            "derived_from": [
                {"id": benchmark_manifest.id, "sha256": dataset_digest(benchmark)},
                {
                    "id": dbo_manifest.id,
                    "file": dbo_file.name,
                    "sha256": sha256_file(dbo_file),
                },
                {
                    "id": dump_dataset.id,
                    "file": dump.name,
                    "sha256": _parent_file_sha(dump_dataset.root, dump.name),
                },
            ],
            "recipe": {
                "script": "resources/text2kgbench/benchmark_rdf.py",
                "git_commit": commit,
                "git_dirty": dirty,
                "input": "release/dbpedia_webnlg/{train,ground_truth}/*.jsonl",
                "rule": (
                    "dbo: link by local name, as align_ontologies.py; "
                    "dbr: exact resource IRI in the dump, else a unique English rdfs:label"
                ),
                "dump": str(dump),
            },
            "files": {
                "acquisition/text2kgbench/triples/ont_<n>_<name>.nt": (
                    "Text2KGBench source, triples only. One file per DBpedia-WebNLG ontology (19). "
                    "Subjects are dbr:, predicates are dbo:."
                ),
                "acquisition/text2kgbench/mentions.jsonl": (
                    "Sentences of that source, one benchmark triple per line, with ontology id and resolution."
                ),
                "acquisition/text2kgbench/unresolved.jsonl": "Mentions that did not become a triple.",
            },
            "contract": {
                "format": "n-triples",
                "layout": (
                    "acquisition/<source>/ is one acquired source. "
                    "text2kgbench/triples/ holds its triples and mentions.jsonl holds its sentences. "
                    "dbpedia-abstracts/text/<md5>.txt is reserved for English abstracts of the resolved "
                    "triple subjects and is not derived yet. "
                    "kgi-bench/ is reserved for the derived bundles."
                ),
                "graphs": (
                    "acquisition/text2kgbench/triples/ont_<n>_<name>.nt, one file per ontology. "
                    "A sentence belongs to one ontology."
                ),
                "text_filename": "md5 hex of the DBpedia resource IRI, UTF-8, plus .txt",
                "abstract_subjects": "resolved subject IRIs in acquisition/text2kgbench/mentions.jsonl",
                "subjects": DBR,
                "predicates": DBO,
                "splits": "train files, and ground_truth files as the test split. No validation split exists.",
                "literals": "xsd:date, xsd:integer, xsd:decimal, or xsd:string. A unit stays inside the string.",
                "string_range": (
                    "A string-range object that is not a dump resource is kept as xsd:string."
                ),
            },
            "limitations": [
                "Name matching only, same as text2kgbench-v1-dbo. Unlinked relations are listed in acquisition/text2kgbench/unresolved.jsonl.",
                "A relation whose label contains '/' emits one triple per linked dbo: part (associatedBand/associatedMusicalArtist).",
                "Resolution uses only IRIs and English labels present in the given dump. No redirects and no remote lookup.",
                "WebNLG names come from an older DBpedia. A 2022 resource that was renamed is unresolved.",
                "The Wikidata-TekGen track, including its validation split, is not part of this graph.",
            ],
            "used_by": ["resources/text2kgbench"],
        },
    ).write()
    return stats


def _dataset_root(payload_file: Path) -> Path:
    """``data/<id>/<file>`` or ``data/<id>/selected.nt.bz2`` -> the dataset directory."""
    return payload_file.parent


def _write_jsonl(path: Path, rows: list[dict[str, object]]) -> None:
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("benchmark", type=Path, help="text2kgbench-v1 dataset directory")
    parser.add_argument("dbo", type=Path, help="DBpedia ontology dataset directory")
    parser.add_argument("dump", type=Path, help="local DBpedia N-Triples file (.nt or .nt.bz2)")
    parser.add_argument("output", type=Path, help="output dataset directory (must not exist)")
    args = parser.parse_args(argv)

    dbo = args.dbo / "dbo-snapshots.ttl" if args.dbo.is_dir() else args.dbo
    try:
        stats = build(args.benchmark, dbo, args.dump, args.output)
    except FileExistsError as exc:
        sys.exit(str(exc))
    print(
        f"triples in {stats['triples_in']:,}  "
        f"unique {stats['unique_triples']:,}  "
        f"unresolved mentions {stats['unresolved_mentions']:,}"
    )
    print(f"done: {args.output}")


if __name__ == "__main__":
    main()
