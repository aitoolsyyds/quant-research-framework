"""Explicit RG projection. Data consumers retain their own as-of and purpose admission."""
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
import os

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

PRICE_FIELDS = ("high", "low", "close", "closeadj", "closeunadj", "volume")
COLUMNS = ("ticker", "date", "permaticker", "source_row_id", "field_issue_mask",
           "lastupdated", "available_at", *PRICE_FIELDS)
VIRTUAL = ("native_security_id", "security_id", "native_key_state", "ordinary_observation_ready",
           "parquet_physical_ordinal", "source_row_group", "source_row_offset", "source_file_id",
           "source_snapshot_id", "unit_version", "availability_model_id",
           "source_lastupdated_date", "published_at", "available_at", "assumed_available_at")


def _layout(metadata, rg):
    group = metadata.row_group(rg)
    chunks = [group.column(i) for i in range(group.num_columns)]
    by_name = {c.path_in_schema: c for c in chunks}
    out = []
    for name in COLUMNS:
        col = by_name[name]
        start = min(x for x in (col.dictionary_page_offset, col.data_page_offset) if x is not None and x > 0)
        out.append(dict(column=name, offset=start, compressed_bytes=col.total_compressed_size))
    return group.num_rows, out


def _bound_stat(path, part):
    st = path.stat()
    if (st.st_size, st.st_mtime_ns) != (part["bytes"], part["mtime_ns"]):
        raise ValueError(f"Typed part stat drift: {path}")
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns


def _purpose_table(adapter, raw, clock):
    fields = list(COLUMNS[:2]) + list(PRICE_FIELDS) + ["field_issue_mask", *VIRTUAL]
    out = adapter._logical(raw, False, fields)
    out = out.append_column("source_row_id", raw["source_row_id"])
    # The physical name is available_at, but only the G2 assumed clock has that meaning.
    # LegacyStocks emits the true published_at/available_at as typed NULLs.
    ready = pc.less_equal(out["assumed_available_at"], clock)
    out = out.append_column("assumed_ready_by_request", ready)
    for field in PRICE_FIELDS:
        quality = adapter.purpose_field_quality(out, [field])
        value = out[field]
        domain = pc.greater_equal(value, 0) if field == "volume" else pc.greater(value, 0)
        domain = pc.and_kleene(pc.is_finite(value), domain)
        out = out.append_column(f"{field}_purpose_quality_ready", quality)
        out = out.append_column(f"{field}_domain_ready", domain)
        usable = pc.and_kleene(pc.and_kleene(quality, domain), ready)
        out = out.append_column(f"{field}_usable_by_request", usable)
    return out.replace_schema_metadata({
        b"scope": b"EXPLICIT_TYPED_PARTS_SELECTED_NATIVE_AND_DATES",
        b"availability_policy": b"assumed_model",
        b"source_observation": b"observed rows only; consumer completes calendar with explicit absence",
    })


def iter_projection(plan, descriptor, legacy, ranges, *, native_ids, start, end, model_id,
                    as_of, limits, ledger, batch_size=4096):
    """Yield bounded Arrow record batches. Commit only after successful exhaustion.

    `legacy` and `ranges` are the pinned G2 module and A34 bounded reader definitions.
    Bounds and row group ranges are supplied explicitly by the caller.
    """
    if tuple(plan["logical_columns"]) != COLUMNS:
        raise ValueError("Expected the exact A60 physical columns")
    ids = {legacy.exact_native(x) for x in native_ids}
    start, end = legacy.day(start), legacy.day(end)
    window_start, window_end = map(legacy.day, plan["input_range"])
    if not window_start <= start <= end <= window_end:
        raise ValueError("Request date interval is outside the bound plan")
    if model_id != descriptor["availability_model_id"]:
        raise ValueError("The exact G2 assumed clock model is required")
    clock_value = datetime.fromisoformat(as_of.replace("Z", "+00:00")) if isinstance(as_of, str) else as_of
    if not isinstance(clock_value, datetime) or clock_value.utcoffset() is None:
        raise ValueError("An aware decision clock is required")
    clock = pa.scalar(clock_value.astimezone(timezone.utc), pa.timestamp("ns", "UTC"))
    if type(batch_size) is not int or not 1 <= batch_size <= 65536:
        raise ValueError("Invalid batch size")
    entries = plan["physical_parts"]
    allowed = {p["path"]: p for p in descriptor["parts"] if p["kind"] == "typed"}
    paths = set()
    planned_ids = set()
    for entry in entries:
        part = entry["source"]
        path = part["path"]
        if path in paths or part != allowed.get(path):
            raise ValueError("Unexpected or duplicate typed part")
        paths.add(path)
        entry_ids = {legacy.exact_native(x) for x in entry["selected_native_ids"]}
        if any(x % 64 != part["bucket"] for x in entry_ids):
            raise ValueError("Plan native ID is in the wrong typed bucket")
        planned_ids.update(entry_ids)
        rgs = [g["row_group"] for g in entry["row_groups"]]
        if len(set(rgs)) != len(rgs) or any(type(g) is not int or not 0 <= g < part["row_groups"] for g in rgs):
            raise ValueError("Invalid or duplicate plan row group")
    if ids - planned_ids:
        raise ValueError("Request includes an unplanned native ID")
    if not ids or not any(entry["row_groups"] for entry in entries):
        ledger.update(empty_selection=True, complete=True, files=[],
                      counts={"footer": 0, "body": 0, "decoded": 0, "selected": 0})
        return

    # Constructor of LegacyStocks eagerly reads the overlay files. For this metadata-proven
    # typed-only scope use its pure emitter, locator and purpose mask methods directly.
    adapter = object.__new__(legacy.LegacyStocks)
    adapter.spec = descriptor
    seen_keys = set()
    seen_ordinals = set()
    consumed = {"footer": 0, "body": 0, "decoded": 0, "selected": 0}
    ledger.update(counts=consumed, files=[], skipped=[])
    for entry in entries:
        part = entry["source"]
        own_ids = ids.intersection(entry["selected_native_ids"])
        groups = entry["row_groups"]
        if not own_ids or not groups:
            ledger["skipped"].append(dict(path=part["path"], body_opens=0))
            continue
        path = Path(part["path"])
        identity = _bound_stat(path, part)
        id_set = pa.array(sorted(own_ids), type=pa.int64())
        file_log = dict(path=str(path), identity_before=identity, row_groups=[])
        ledger["files"].append(file_log)
        with path.open("rb", buffering=0) as stream:
            st = os.fstat(stream.fileno())
            if (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns) != identity:
                raise ValueError(f"Opened handle differs from accepted stat: {path}")
            class Meter(ranges.Guarded):
                def read(self, size=-1):
                    offset = self.tell()
                    buffer = super().read(size)
                    file_log.setdefault("reads", []).append(dict(
                        phase=self.phase, offset=offset, bytes=len(buffer), sha256=sha256(buffer).hexdigest()))
                    consumed[self.phase.lower()] += len(buffer)
                    return buffer

            meter = Meter(stream, part["bytes"], limits["footer"] - consumed["footer"],
                          limits["body"] - consumed["body"])
            metadata, _ = ranges.footer(meter)
            if metadata.num_rows != part["rows"] or metadata.num_row_groups != part["row_groups"]:
                raise ValueError("Typed footer shape drift")
            footer_start = part["bytes"] - 8 - metadata.serialized_size
            for group in groups:
                n, chunks = _layout(metadata, group["row_group"])
                if n != group["rows"] or chunks != group["chunks"]:
                    raise ValueError("Typed footer column-range drift")
                for chunk in chunks:
                    lo = chunk["offset"]
                    hi = lo + chunk["compressed_bytes"]
                    if not 4 <= lo < hi <= footer_start:
                        raise ValueError("Column span outside typed data segment")
            meter.phase = "BODY"
            parquet = pq.ParquetFile(pa.PythonFile(meter, mode="r"), metadata=metadata, pre_buffer=False)
            for group in groups:
                spans = sorted((c["offset"], c["offset"] + c["compressed_bytes"]) for c in group["chunks"])
                meter.ranges = []
                for lo, hi in spans:
                    if meter.ranges and lo == meter.ranges[-1][1]:
                        meter.ranges[-1] = (meter.ranges[-1][0], hi)
                    else:
                        meter.ranges.append((lo, hi))
                if consumed["decoded"] + group["rows"] > limits["decoded"]:
                    raise ValueError("Decoded row budget would be exceeded")
                group_log = dict(row_group=group["row_group"], columns=list(COLUMNS),
                                 calls=1, decoded_rows=0, selected_rows=0)
                file_log["row_groups"].append(group_log)
                for batch in parquet.iter_batches(row_groups=[group["row_group"]], columns=list(COLUMNS),
                                                  use_threads=False, batch_size=batch_size):
                    consumed["decoded"] += batch.num_rows
                    group_log["decoded_rows"] += batch.num_rows
                    key_filter = pc.is_in(batch["permaticker"], value_set=id_set)
                    date_filter = pc.and_(pc.greater_equal(batch["date"], pa.scalar(start)),
                                          pc.less_equal(batch["date"], pa.scalar(end)))
                    selected = batch.filter(pc.fill_null(pc.and_(key_filter, date_filter), False))
                    if not selected.num_rows:
                        continue
                    consumed["selected"] += selected.num_rows
                    if consumed["selected"] > limits["selected"]:
                        raise ValueError("Selected row budget exceeded")
                    keys = zip(selected["permaticker"].to_pylist(), selected["date"].to_pylist())
                    for key, ordinal in zip(keys, selected["source_row_id"].to_pylist()):
                        if key in seen_keys or ordinal in seen_ordinals:
                            raise ValueError(f"Duplicate native session: {key}")
                        seen_keys.add(key)
                        seen_ordinals.add(ordinal)
                    group_log["selected_rows"] += selected.num_rows
                    yield from _purpose_table(adapter, pa.Table.from_batches([selected]), clock).to_batches()
                if group_log["decoded_rows"] != group["rows"]:
                    raise ValueError("Incomplete planned row group")
            parquet.close()
        file_log["identity_after"] = _bound_stat(path, part)
        if file_log["identity_after"] != identity:
            raise ValueError("Typed file changed during projection")
    ledger["complete"] = True


def bind_a60_plan(plan, descriptor, overlay_proof, archive_members):
    """Check the fixed A60 scope and return archived SHA evidence for each typed file.

    The caller pins the metadata buffers before passing their parsed content. Archive
    SHA identifies the frozen whole file. Only metadata and selected ranges are checked
    on local reads, so the archived whole-file SHA is never described as a live rehash.
    """
    allowed = {p["path"]: p for p in descriptor["parts"] if p["kind"] == "typed"}
    ids, sources = set(), {}
    row_groups = rows = body_bytes = 0
    if tuple(plan["logical_columns"]) != COLUMNS or len(plan["physical_parts"]) != 15:
        raise ValueError("Unexpected A60 column or file count")
    for entry in plan["physical_parts"]:
        part = entry["source"]
        path = part["path"]
        if part != allowed.get(path) or path in sources:
            raise ValueError("A60 part outside registered typed store")
        member = archive_members[path]
        if (member["bytes"], member["mtime_ns"]) != (part["bytes"], part["mtime_ns"]):
            raise ValueError("Archive and descriptor stat differ")
        digest = member["sha256"]
        if len(digest) != 64 or len(bytes.fromhex(digest)) != 32:
            raise ValueError("Missing archived member SHA")
        sources[path] = member
        ids.update(entry["selected_native_ids"])
        for group in entry["row_groups"]:
            if tuple(c["column"] for c in group["chunks"]) != COLUMNS:
                raise ValueError("Plan row group column set drift")
            size = sum(c["compressed_bytes"] for c in group["chunks"])
            if size != group["compressed_bytes"]:
                raise ValueError("Plan row group byte count drift")
            row_groups += 1
            rows += group["rows"]
            body_bytes += size
    if (row_groups, rows, body_bytes) != (172, 10717434, 331074381):
        raise ValueError("A60 physical scope drift")
    if len(ids) != 15 or ids != set(overlay_proof["selected_native_ids"]) or ids.intersection(overlay_proof["overlay_actual_native_scope"]):
        raise ValueError("Typed-only overlay exclusion is outside its proved native scope")
    return sources
