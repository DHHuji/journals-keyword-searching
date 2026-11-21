import argparse
import csv
import json
import sys
from pathlib import Path

from outputs_combine_v3 import (
    SEARCH_RESULTS_DIR,
    _analysis_fieldnames,
    _load_metadata,
    _sentiment_fields,
    _theme_fields,
)


def _parse_run(value):
    label, sep, path = value.partition("=")
    if not sep or not label or not path:
        raise argparse.ArgumentTypeError(f"expected LABEL=PATH, got {value!r}")
    return label, Path(path)


def _country_matches(source_key, focal_country):
    normalized = focal_country.strip().lower().replace(" ", "_")
    return normalized in source_key.removeprefix("works_").split("_or_")


def _merge_rows(rows):
    merged = dict(rows[0])
    for row in rows[1:]:
        for field, value in row.items():
            existing = str(merged.get(field, ""))
            if value not in ("", None) and str(value) != existing and str(value) not in existing.split(";"):
                merged[field] = f"{merged[field]};{value}" if merged.get(field) not in ("", None) else value
    return merged


def _metadata_row(metadata, record_id, focal_country):
    candidates = [
        (source_key, source["rows"][record_id])
        for source_key, source in metadata.items()
        if record_id in source["rows"]
    ]
    for source_key, rows in candidates:
        if _country_matches(source_key, focal_country):
            return _merge_rows(rows)
    return _merge_rows(candidates[0][1]) if candidates else None


def _rows_from_raw_objects(objects, path, analysis, metadata):
    rows = []
    for obj in objects:
        record_id = obj.get("record_id", "")
        focal_country = obj.get("focal_country", "")
        metadata_row = _metadata_row(metadata, record_id, focal_country)
        if metadata_row is None:
            print(f"WARNING: {path.name} {record_id} not found in works metadata", file=sys.stderr)
            metadata_row = {"id": record_id}
        row = dict(metadata_row)
        row.update({
            "source_file": path.name,
            "record_id": record_id,
            "focal_country": focal_country,
        })
        row.update(_sentiment_fields(obj) if analysis == "sentiment" else _theme_fields(obj))
        rows.append(row)
    return rows


def _load_rows(path, analysis, metadata):
    with path.open(encoding="utf-8-sig") as f:
        if path.suffix == ".jsonl":
            objects = [json.loads(line) for line in f if line.strip()]
            return _rows_from_raw_objects(objects, path, analysis, metadata)
        data = json.load(f)
    if isinstance(data, dict):
        return _rows_from_raw_objects(list(data.values()), path, analysis, metadata)
    return data


def merge(analysis, runs, output_csv):
    metadata, metadata_fields = _load_metadata()
    def key(row):
        return row.get("id") or row.get("record_id", ""), row.get("focal_country", "").lower()

    all_rows = []
    for label, path in runs:
        rows = _load_rows(path, analysis, metadata)
        grouped = {}
        for row in rows:
            grouped.setdefault(key(row), []).append(row)
        kept = []
        for group in grouped.values():
            row = _merge_rows(group)
            row["source_model"] = label
            if analysis == "themes":
                row["num_themes"] = len(json.loads(row.get("themes_json") or "[]"))
            kept.append(row)
        print(f"{label}: {len(kept)} rows from {path} ({len(rows) - len(kept)} duplicates dropped)")
        all_rows.extend(kept)

    models_by_key = {}
    for row in all_rows:
        models_by_key.setdefault(key(row), set()).add(row["source_model"])
    for row in all_rows:
        row["models_count"] = len(models_by_key[key(row)])

    labels = [label for label, _ in runs]
    all_rows.sort(key=lambda row: (*key(row), labels.index(row["source_model"])))

    analysis_fields = [field for field in _analysis_fieldnames(analysis) if field not in ("model", "focal_country")]
    if analysis == "themes":
        analysis_fields.insert(analysis_fields.index("themes_json") + 1, "num_themes")
    fieldnames = (
        ["source_model", "models_count"]
        + [field for field in metadata_fields if field != "focal_country"]
        + ["focal_country"]
        + analysis_fields
    )
    output_csv.parent.mkdir(parents=True, exist_ok=True)
    with output_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(all_rows)
    print(f"Wrote {len(all_rows)} rows ({len(models_by_key)} work/country pairs) to {output_csv}")
    return 0


def main():
    parser = argparse.ArgumentParser(description="Merge v3 sentiment or themes results from several models into one CSV.")
    parser.add_argument("analysis", choices=("sentiment", "themes"))
    parser.add_argument(
        "--run",
        type=_parse_run,
        action="append",
        required=True,
        help="LABEL=PATH; PATH is a raw .jsonl of model outputs, a .json dict of raw outputs keyed by record ID, or a combined .json from outputs_combine_v3.py. Repeatable.",
    )
    parser.add_argument("--output-csv", type=Path)
    args = parser.parse_args()
    output_csv = args.output_csv or SEARCH_RESULTS_DIR / f"llm_outputs_v3_{args.analysis}_all_models.csv"
    return merge(args.analysis, args.run, output_csv)


if __name__ == "__main__":
    raise SystemExit(main())
