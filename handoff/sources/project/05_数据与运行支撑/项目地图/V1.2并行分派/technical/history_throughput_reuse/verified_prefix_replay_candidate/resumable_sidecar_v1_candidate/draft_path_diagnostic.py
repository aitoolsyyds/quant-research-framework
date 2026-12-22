"""Preserve evidence when the original C140 reader rejects a new draft member path."""
from pathlib import Path
from types import FunctionType

from sidecar import Dispatch, contextual_run as original_contextual_run


def identity(path):
    try:
        st = path.lstat()
    except OSError as error:
        return {"errno": error.errno}
    return {"device": st.st_dev, "inode": st.st_ino, "mode": st.st_mode}


def member_paths(owner, folder, tables):
    records = []
    for name in ("facts", "clock", "contract", "envelope", "evidence_refs", "path_refs", "shared"):
        raw = tables[name]["path"]
        supplied = Path(raw)
        expected = folder / f"{name}.parquet"
        resolved = None
        if supplied.is_absolute() and supplied.is_relative_to(owner) and ".." not in supplied.parts:
            try:
                resolved = supplied.resolve(strict=True)
            except (OSError, RuntimeError):
                pass
        records.append({"table": name, "raw": raw, "expected": str(expected),
                        "lexical_match": supplied == expected,
                        "resolved": str(resolved) if resolved is not None else None,
                        "expected_lstat": identity(expected),
                        "resolved_lstat": identity(resolved) if resolved is not None and resolved.is_relative_to(owner) else None})
    return records


class ObservedDraftDispatch(Dispatch):
    def __call__(self, codec, commit, folder, book, window, *, absorb, visit=None):
        try:
            return super().__call__(codec, commit, folder, book, window, absorb=absorb, visit=visit)
        except ValueError as error:
            owner = self.scope.owner
            if (str(error) == "COMPACT_MEMBER_PATH" and not absorb and folder.parent == owner
                    and folder.name.startswith(".block_pending_") and not folder.is_symlink()):
                note = {"decision": "ORIGINAL_NEW_DRAFT_MEMBER_PATH_REFUSED", "path": str(folder), "formal_credit": 0}
                try:
                    note["members"] = member_paths(owner, folder, commit["tables"])
                except (OSError, RuntimeError, TypeError, KeyError) as diagnostic_error:
                    note["diagnostic_error"] = type(diagnostic_error).__name__
                self.events.append(note)
            raise


def contextual_run(original_run, scope, authority, events):
    """Use the original scope/code checks and capture evidence without loosening the reader."""
    builder = FunctionType(original_contextual_run.__code__,
                           original_contextual_run.__globals__ | {"Dispatch": ObservedDraftDispatch})
    return builder(original_run, scope, authority, events)
