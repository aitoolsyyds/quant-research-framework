"""Materialize the full-year request, fixed comparison and native controls."""
from csv import DictReader
from decimal import Decimal, localcontext
from gzip import open as gzip_open
from pathlib import Path
import shutil

from common import *


def copy(path, target):
    with path.open("rb") as src, target.open("xb") as dst:
        shutil.copyfileobj(src, dst)
    new = pin(target)
    need(new == pin(path) | {"path": str(target)}, "COPY_PIN")
    return new


def native_wire_write(path, value):
    with path.open("xb") as stream:
        stream.write(encoded(value))
    return pin(path)


def clone_product(src, dest, baseline_pins=None):
    folder = dest / str(NATIVE)
    folder.mkdir(parents=True)
    root = read(src / "READY.json")
    native_file = match(root["natives"][0])
    native_doc = read(native_file)
    window = copy(native_file.parent / "coordinate_window.parquet", folder / "coordinate_window.parquet")
    blocks = []
    for ref in native_doc["blocks"]:
        member = match(ref)
        commit = read(member)
        block = folder / member.parent.name
        block.mkdir()
        tables = {name: copy(match(item), block / (name + ".parquet")) for name, item in commit["tables"].items()}
        blocks.append(native_wire_write(block / "COMMIT.json", commit | dict(window=window, tables=tables)))
    nested = native_wire_write(folder / "READY.json", native_doc | dict(blocks=blocks))
    result = native_wire_write(dest / "READY.json", root | dict(natives=[nested]))
    scope = write(dest / "SCOPE.json", root["binding"])
    if baseline_pins:
        frames = folder / "source_frame"
        frames.mkdir()
        for ref in baseline_pins:
            path = match(ref)
            copy(path, frames / path.name)
    return dict(ready=result, scope=scope, blocks=len(blocks))


def expectancy(req, release, days):
    from pyarrow.parquet import ParquetFile

    source = match(release["frozen_frame"]["data"])
    columns = ["native_security_id", "date", "close", "close_purpose_quality_ready", "close_domain_ready"]
    rows = ParquetFile(source).read(columns=columns).to_pylist()
    close = {row["date"].isoformat(): row for row in rows}
    need(len(close) == len(rows) and all(row["native_security_id"] == NATIVE for row in rows), "SEALED_NATIVE_DATES")
    with gzip_open(match(req["calendar"]), "rt", newline="") as stream:
        sessions = [row["session_date"] for row in DictReader(stream)]
    need(sessions == sorted(set(sessions)), "UNIQUE_SESSION_AXIS")
    index = {day: i for i, day in enumerate(sessions)}
    expected = []
    with localcontext() as context:
        context.prec = 70
        for day in days:
            cursor = index[day]
            dates = sessions[cursor - 4:cursor + 1]
            cells = [close[d] for d in dates]
            need(len(dates) == 5 and all(c["close"] > 0 and c["close_purpose_quality_ready"] and
                                        c["close_domain_ready"] for c in cells), "FIVE_QUALIFIED_CLOSES " + day)
            closes = [Decimal.from_float(c["close"]) for c in cells]
            avg = sum(closes) / 5
            value = (sum((close - avg) ** 2 for close in closes) / 4).sqrt() / closes[-1]
            expected.append(dict(key=[day, SECURITY, *STD], sessions=dates,
                                 closes=[float(value) for value in closes], decimal=str(value)))
    return write(EXPECTED, dict(version=VERSION, method="Decimal(70), sample std (n-1), normalized by last close",
                 request=pin(REQUEST), source=release["frozen_frame"]["data"], tolerance=TOL,
                 dates=len(expected), rows=expected))


def build():
    for root in (ENGINE, OUTPUTS, SLOTS):
        root.mkdir()
    v2readback_path = V2 / "MODERATOR_FRESH_SLICE_READBACK.json"
    v2readback = read(v2readback_path)
    need(v2readback["total_structure"] == 1264 and len(v2readback["observed_std_samples"]) == 4 and
         v2readback["unchanged_factor_values"] == 1261, "REQUIRE_ACCEPTED_V2_SLICE")
    for key in ("fresh_scope", "native_check", "native_wait"):
        match(v2readback[key])
    prior = read(V2 / "RELEASE.json")
    v2carrier = match(prior["adapters"]["carrier"])
    previous_path = repr(str(V2 / "outputs"))
    text = v2carrier.read_text()
    need(text.count(previous_path) == 1, "STATIC_ADAPTER_OUTPUT_SITE")
    carrier = ENGINE / "carrier.py"
    with carrier.open("x") as stream:
        stream.write(text.replace(previous_path, repr(str(OUTPUTS))))
    old_lane=match(prior["adapters"]["lane"])
    site="base_supply_sha=req['input_manifest_sha256']"
    old_text=old_lane.read_text()
    need(old_text.count(site)==1,"ORIGINAL_FROZEN_PROVENANCE_SITE")
    lane=ENGINE/"annual_lane.py"
    with lane.open("x") as stream:
        stream.write(old_text.replace(site,"base_supply_sha=req.get('frozen_source_input_sha256', req['input_manifest_sha256'])"))
    structure = read(ORIGINAL / "TARGETS.json")
    days = structure["targets"][str(NATIVE)]
    prep = read(ORIGINAL / "PREFLIGHT.json")
    baseline_ready = pin(BASELINE / "READY.json")
    original_binding = read(match(baseline_ready))["binding"]
    need(days == prep["target_days"] == sorted(set(days)) and len(days) == 252 and len(offset_order(days)) == 63
         and original_binding["schedule"] == digest({str(NATIVE): days}), "FROZEN_YEAR_TARGET")
    from_old=pin(HERE/"ORIGINAL_BASIS.json")
    original_basis=read(match(from_old))
    original_values=original_basis["original_values"]
    need(original_values["snapshot"]=="B54_REAL_D74_C89_2010_3_GENERIC_V1" and
         original_values["input_manifest_sha256"]==original_binding["input"] and
         original_values["target_sha256"]==original_binding["schedule"],"TRUE_ORIGINAL_SOURCE_IDENTITY")
    old_diagnostic = pin(WAVE / "independent_receipt/arithmetic/ROLLING_VERIFICATION.json")
    need(read(match(old_diagnostic))["mismatch_count"] == 3, "ORIGINAL_STRICT_FAILURE")
    independent = pin(WAVE / "MODERATOR_STD5_COMPACT_SHADOW_READBACK.json")
    differences = read(match(independent))["numeric_changes"]
    changes = {key.split("/")[0]: value for key, value in differences.items()}
    need(len(changes) == 3 and all(x["new"] == 0.0 for x in changes.values()), "EXACT_PRIOR_CHANGES")
    frame = BASELINE / str(NATIVE) / "source_frame"
    sealed = read(ORIGINAL / "READBACK.json")["source_frame"]
    need(match(sealed) == frame / "window.parquet", "ORIGINAL_SEALED_FRAME")
    old_progress = []
    for i in range(1, 7):
        run = ORIGINAL / "native" / f"192707_segment{i:03}" / "compute.exit.json"
        segment = ORIGINAL / f"segments/192707_segment{i:03}.json"
        old_progress.append(dict(exit=pin(run), result=pin(segment)))
    ready = read(BASELINE / str(NATIVE) / "READY.json")
    baseline_inventory = pin(BASELINE / str(NATIVE) / "READY.json")
    body_refs = [read(match(ref)) for ref in ready["blocks"]]
    extra = [pin(PIPE / "validation/price265_2010_44/stc_supplement/stc_reference.py")]
    controls = [*prior["original_controls"], *prior["adapters"]["original"], *extra,
                pin(V2 / "REQUEST.json"), pin(V2 / "SLICE_EXPECTED.json")]
    release = dict(version=VERSION, candidate_only=True, original_failure=old_diagnostic, original_binding=original_binding,
                   v2_fresh=pin(v2readback_path), v2_release=pin(V2 / "RELEASE.json"), shadow_independent=independent,
                   approved_old_target=pin(ORIGINAL / "TARGETS.json"), original_ready=baseline_ready,
                   original_native_ready=baseline_inventory, elapsed_original=old_progress,
                   original_check_exit=pin(ORIGINAL / "native/192707_isolated_check/check.exit.json"),
                   frozen_frame=dict(data=sealed, boundary=pin(frame / "BOUNDARY.json"),
                                     manifest=pin(frame / "window_manifest.json")),
                   previous_code=prior["code"], scheduler=prior["scheduler_members"], original_controls=controls,
                   revised_carrier=pin(carrier), revised_lane=pin(lane), c39=prior["models"]["c39"],
                   original_basis=from_old, original_values=original_values,
                   matched_actual_v2_lineage_probe=pin(HERE/"V2_ACTUAL_METADATA_PROBE.json"),
                   dates=[days[0], days[-1]], native=NATIVE, year="2010", bucket=3, keys=79632, blocks=63,
                   expected_numeric_changes=changes,
                   original_compact_tables=441,
                   original_compact_files=[block["tables"] for block in body_refs])
    release_ref = write(RELEASE, release)
    previous_request = read(V2 / "REQUEST.json")
    need(all(previous_request[k]==original_values[k] for k in ("production_profile","reference_only_profile","stc_profile")),
         "EXACT_ORIGINAL_RUNTIME_PROFILES")
    req = previous_request | dict(
        task_id=TASK, component_keys=79632, target_sha256=original_binding["schedule"], release=release_ref,
        input_manifest_sha256=digest(dict(release=release_ref, original=original_binding, supervision=VERSION)),
        output=str(LIVE),snapshot=original_values["snapshot"],frozen_source_input_sha256=original_binding["input"])
    request_ref = write(REQUEST, req)
    expected = expectancy(req, release, days)
    template = read(V1 / "RESULT.json")
    model = read(match(template["compact_reconstruction"]))
    shadow_root = match(model["shadow_root"]).parent
    fixture = clone_product(shadow_root, REHEARSAL)
    v2slice = Path(v2readback["fresh_scope"]["path"]).parent
    data = v2slice / str(NATIVE) / "source_frame"
    replay = clone_product(v2slice, V2_REPLAY, [pin(data / name) for name in
                            ("window.parquet", "window_manifest.json", "BOUNDARY.json")])
    code_refs = [pin(HERE / filename) for filename in ("build.py", "common.py", "native.py", "operate.py", "verify.py", "scheduler_paths.py")]
    pins = [*code_refs, release["revised_carrier"], release["revised_lane"], *release["previous_code"],
            *release["scheduler"], from_old, original_basis["generic_entry"], original_basis["generic_release"], *controls]
    package = write(PACKAGE, dict(version=VERSION, request=request_ref, release=release_ref, expected=expected,
                     pins=list({ref["path"]: ref for ref in pins}.values()), check_fixture=fixture, replay_fixture=replay,
                     formal_credit=0, no_live_slot_issued=True))
    print(encoded(dict(package=package, request=request_ref, expected=expected)).decode())


if __name__ == "__main__":
    build()
