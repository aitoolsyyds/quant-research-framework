"""Check migrated files through their original paths against a delivery manifest."""

import argparse
from hashlib import file_digest
import json
from pathlib import Path


def verify(source, destination):
    if not source.is_symlink() or source.resolve(strict=True) != destination:
        raise ValueError("Original entry does not resolve to the expected destination")
    manifest_path = next((parent / "delivery_manifest.json" for parent in source.parents
                          if (parent / "delivery_manifest.json").is_file()), None)
    if manifest_path is None:
        raise FileNotFoundError(f"No delivery manifest for {source}")
    manifest = json.loads(manifest_path.read_bytes())
    single_file = source.is_file()
    expected = {}
    records = manifest["files"] if "files" in manifest else manifest["members"]
    if isinstance(records, dict):
        records = records.values()
    for entry in records:
        path = Path(entry["path"])
        if path == source or (not single_file and path.is_relative_to(source)):
            if path in expected:
                raise ValueError(f"Duplicate manifest entry: {path}")
            expected[path] = entry
    contents = [source] if single_file else list(source.rglob("*"))
    if any(path != source and (path.is_symlink() or not (path.is_file() or path.is_dir())) for path in contents):
        raise ValueError("Directory contains a nested link or an unsupported file")
    if not expected or expected.keys() != {path for path in contents if path.is_file()}:
        raise ValueError("Manifest does not cover the exact set of migrated files")
    for path, entry in expected.items():
        with path.open("rb") as stream:
            if path.stat().st_size != entry["bytes"] or file_digest(stream, "sha256").hexdigest() != entry["sha256"]:
                raise ValueError(f"Manifest verification failed through the original path: {path}")
            if path.suffix == ".parquet":
                from pyarrow.parquet import ParquetFile

                stream.seek(0)
                parquet = ParquetFile(stream)
                rows = 0
                for batch in parquet.iter_batches(batch_size=4096, use_threads=False):
                    batch.validate(full=True)
                    rows += batch.num_rows
                if rows != parquet.metadata.num_rows:
                    raise ValueError(f"Parquet row count does not match the footer: {path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    verify(args.source, args.destination)
