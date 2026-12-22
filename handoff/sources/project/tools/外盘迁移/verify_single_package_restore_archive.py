"""Read the restored cloud archive from the original paths and verify the frozen bytes."""
from hashlib import file_digest, sha256
import json
from pathlib import Path, PurePosixPath
import sys
import tarfile


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def verify(source, destination):
    assert source.resolve(strict=True) == destination.resolve(strict=True)
    base = next(path for path in source.parents if path.name == "cloud_split_contracts_v1")
    delivery = read(base / "delivery_manifest.json")
    extracted = read(base / "verified_partial_extraction.json")
    if source.name == "reassembled.tar":
        chunks = sorted((base / item["relative"], item) for item in delivery["downloaded_objects"]
                        if ".tar.part" in item["relative"])
        assembled = sha256()
        length = 0
        for file, item in chunks:
            assert file.stat().st_size == item["bytes"] and digest(file) == item["sha256"]
            with file.open("rb") as stream:
                for block in iter(lambda: stream.read(2**20), b""):
                    assembled.update(block)
                    length += len(block)
        assert length == source.stat().st_size and assembled.hexdigest() == extracted["verified_package_sha256"] == digest(source)
        expected = {item["relative"]: item for item in extracted["files"]}
        names = set()
        with tarfile.open(source, "r:") as archive:
            for member in archive:
                name = PurePosixPath(member.name)
                assert member.isfile() and not name.is_absolute() and ".." not in name.parts
                assert member.name not in names
                names.add(member.name)
                record = expected[member.name]
                with archive.extractfile(member) as stream:
                    assert member.size == record["bytes"] and file_digest(stream, "sha256").hexdigest() == record["sha256"]
                restored = base / "restored_project" / member.name
                state = restored.stat()
                assert state.st_size == record["bytes"] and state.st_mtime_ns == record["mtime_ns"]
                assert digest(restored) == record["sha256"]
        assert names == expected.keys()
        assert read(base / "command_execution.json")["exit"] == 0
        return {"members": len(names), "source_objects": len(chunks), "archive_bytes": length,
                "archive_sha256": assembled.hexdigest(), "coverage": extracted["coverage"]}
    pins = {item["relative"]: item for item in delivery["small_artifacts"]}
    pin = pins[str(source.relative_to(base))]
    assert source.stat().st_size == pin["bytes"] and digest(source) == pin["sha256"]
    return {"verified_file": source.name, "bytes": pin["bytes"]}


if __name__ == "__main__":
    print(json.dumps(verify(*map(Path, sys.argv[1:])), ensure_ascii=False))
