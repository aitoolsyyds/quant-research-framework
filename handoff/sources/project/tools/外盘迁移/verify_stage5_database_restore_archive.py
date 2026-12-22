"""Replay the original read-only query proof without writing over its receipt."""

from contextlib import redirect_stdout
from hashlib import file_digest
from io import StringIO
import json
from pathlib import Path
import runpy
import sys
from unittest.mock import patch


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def verify(source, dest):
    assert source.resolve(strict=True) == dest.resolve(strict=True)
    attempt = source.parent
    root = attempt.parent
    restore = read(attempt / "restore_receipt.json")
    database = attempt / "research.duckdb"
    assert (attempt / "project").is_dir() and not (attempt / "research.duckdb.wal").exists()
    assert digest(database) == restore["rebuilt_database_sha256"]
    assert digest(attempt / "original_research.duckdb") == restore["original_database_sha256"]
    probe = root / "probe_database.py"
    proof_path = attempt / "database_query_proof.json"
    existing = proof_path.read_bytes() if proof_path.is_file() else None
    observed = {}

    def capture(path, content, *args, **kwargs):
        assert path == proof_path and not observed
        observed.update(json.loads(content))
        return len(content)

    with patch.object(sys, "argv", [str(probe), str(attempt)]), patch.object(Path, "write_text", capture), redirect_stdout(StringIO()):
        runpy.run_path(str(probe), run_name="__main__")
    assert observed["status"] == "PASS" and observed["new_readonly_connection"] is True
    assert observed["unsupported_Decimal256_columns"] == 19 and len(observed["queries"]) == 3
    if existing is not None:
        expected = json.loads(existing)
        assert observed == expected and proof_path.read_bytes() == existing
    else:
        assert not proof_path.exists()
    assert digest(database) == restore["rebuilt_database_sha256"]
    arrow = read(attempt / "current_arrow_query_proof.json")
    return {"attempt": attempt.name, "sql_views": observed["views"], "small_sql_queries": len(observed["queries"]),
            "previous_sql_proof_present": existing is not None, "arrow_record_status": arrow["status"],
            "prior_source_snapshot_preserved": True}


if __name__ == "__main__":
    print(json.dumps(verify(*(Path(value) for value in sys.argv[1:])), ensure_ascii=False))
