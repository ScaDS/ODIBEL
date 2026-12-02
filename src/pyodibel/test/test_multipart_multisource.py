"""Round-trip for the multipart MovieKG bundle writer."""

import json

from pyodibel.datasets.mp_mf.multipart_multisource import (
    Dataset,
    EntitiesRow,
    LinksRow,
    MatchesRow,
    SourceType,
    load_dataset,
)


def test_dataset_roundtrip_and_overlap(tmp_path):
    dataset = Dataset(root=tmp_path)
    dataset.set_entities_master(["a", "b", "c"])
    dataset.set_splits(0, 2)

    entities = [
        EntitiesRow(entity_id=name, entity_label=name, entity_type="Film", dataset="dataset")
        for name in ("a", "b", "c")
    ]
    links = [LinksRow(doc_id=row.entity_id, entity_id=row.entity_id, entity_type="Film", dataset="dataset") for row in entities]
    matches = [MatchesRow(left_dataset="split_0", right_dataset="split_1", left_id="a", right_id="a", entity_type="Film")]

    for split_id, rows in ((0, entities), (1, entities[:2])):
        split = dataset.splits[f"split_{split_id}"]
        split.set_index(rows)
        split.set_sources([SourceType.rdf, SourceType.text])
        split.sources[str(SourceType.rdf)].meta.set_entities(rows)
        split.sources[str(SourceType.rdf)].meta.set_matches(matches)
        split.sources[str(SourceType.text)].meta.set_links(links)

    written = json.loads(json.dumps(dataset.model_dump(), default=str, sort_keys=True))
    loaded = load_dataset(tmp_path)
    read_back = json.loads(json.dumps(loaded.model_dump(), default=str, sort_keys=True))
    assert read_back["splits"].keys() == written["splits"].keys()
    assert set(loaded.splits) == {"split_0", "split_1"}
    overlap = {str(pair): counts for pair, counts in dataset.overlap_matrix().items()}
    assert overlap["('split_0', 'split_1')"]["cnt"] == 2
