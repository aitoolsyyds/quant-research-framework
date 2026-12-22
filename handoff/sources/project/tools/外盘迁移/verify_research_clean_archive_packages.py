"""Verify the local generated archives without extracting or sending any member."""

from hashlib import file_digest
import json
from pathlib import Path, PurePosixPath
import sys
import tarfile


def read(path):
    return json.loads(path.read_bytes())


def verify(source, target):
    assert source.resolve(strict=True) == target.resolve(strict=True)
    root = source.parent.parent
    sizes = {"clean_metadata_derived_unique_objects.tar.gz": 106, "F3_clean_fixed.tar.gz": 25,
             "F4_clean_increment_v1.tar.gz": 36, "archive_catalog_v2.tar.gz": 7}
    members = sizes[source.name]
    receipt, = [ref for ref in read(root / "final_package_hashes.json") if ref["path"] == str(source)]
    with source.open("rb") as stream:
        assert source.stat().st_size == receipt["bytes"]
        assert file_digest(stream, "sha256").hexdigest() == receipt["sha256"]
    selected = {}
    if source.name == "clean_metadata_derived_unique_objects.tar.gz":
        selected = {
            ref["proposed_archive_path"]: ref for ref in read(root / "selected_objects.json")
            if ref.get("group") == "clean_metadata_derived" and ref.get("upload_mode") == "tar_member"
        }
        assert len(selected) == members
    found = set()
    member_bytes = 0
    with tarfile.open(source, "r|gz") as archive:
        for item in archive:
            name = PurePosixPath(item.name)
            assert item.isfile() and not name.is_absolute() and ".." not in name.parts
            assert "raw" not in name.parts and item.name not in found
            found.add(item.name)
            member_bytes += item.size
            if selected:
                ref = selected[item.name]
                assert int(ref["bytes"]) == item.size
                with archive.extractfile(item) as stream:
                    assert file_digest(stream, "sha256").hexdigest() == ref["sha256"], item.name
    assert len(found) == members
    return {"package": source.name, "members": members, "member_bytes": member_bytes,
            "individual_member_digests_checked": len(selected), "original_package_digest_match": True}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:]))))
