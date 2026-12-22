"""Cold-read old output and reproduce only the frozen independent numeric samples."""
from collections import Counter
from datetime import datetime
from pathlib import Path
import sys

import launch

prior = launch.prior
E = launch.E
HISTORICAL_NATIVE = 114563


def old_launch(ctx):
    _, _, _, _, _, wanted, _, proof = ctx
    old = launch.WORK.parent / "2010_03_176451"
    descriptor = prior.read(old / "PREFLIGHT.json")
    unchanged = []
    for source in descriptor["original_controls"]:
        name = Path(source["path"]).name
        assert prior.pin(Path(source["path"])) == source
        copied = prior.pin(old / name)
        assert copied == source | {"path": str(old / name)}
        unchanged.append(copied)
    journal = launch.WORK.parent / "C0_COMMANDS.jsonl"
    from json import loads
    attempts = [loads(line) for line in journal.read_bytes().splitlines()]
    assert attempts and all(r["exit_code"] == 75 and "SHARED_V12_HEAVY_LOCK_BUSY" in r["stderr"]
                            for r in attempts)
    assert not launch.old_attempt_paths(176451)
    samples = [r["key"] for r in wanted if r["key"][1] == "SHARADAR:176451"]
    assert set(map(tuple, samples)) == set(map(tuple, descriptor["prespecified_sample_keys"]))
    return dict(
        native=176451, prior_state="PREFLIGHT_ONLY_SHARED_LOCK_BUSY", attempts=len(attempts),
        attempts_proof=prior.pin(journal), staged_controls=unchanged, last_attempt=attempts[-1],
        target_keys=descriptor["target_component_keys"], produced_keys=0,
        prior_root_proof=prior.pin(old / "PREFLIGHT.json"), frozen_oracle_phase=proof,
        frozen_sample_keys=samples,
    )


def independent_samples(ctx):
    _, scope, target, prespecified, expected, wanted, _, _ = ctx
    source = prior.PIPE / "validation/price265_2010_44"
    sys.path.insert(0, str(source / "stc_supplement"))
    sys.path.insert(0, str(source))
    import oracle
    import plan
    import prepare_stc

    assert Path(oracle.__file__).parent == Path(plan.__file__).parent == source
    assert Path(prepare_stc.__file__).parent == source / "stc_supplement"
    plan.HERE, plan.YEAR, plan.BUCKET = launch.WORK, prior.YEAR, prior.BUCKET
    plan.END = prior.YEAR + "-12-31"
    plan.OPENED, plan.LEDGER = set(), []
    plan.BODY_CAP = scope["prepared_bytes"] + scope["qual_npz"]["bytes"]
    oracle.pa.set_cpu_count(2)
    oracle.pa.set_io_thread_count(2)
    clocks = plan.calendar(scope)
    dates = list(clocks)
    positions = {d: i for i, d in enumerate(dates)}
    native_index = plan.document(scope["native_index"])
    core = oracle.load_public(oracle.B129, oracle.B129_SHA, "_wave2_decimal_math")
    frame = oracle.load_public(oracle.C89, oracle.C89_SHA, "_wave2_frame_sha")
    coordinates = [r for r in prespecified["samples"] if r["native"] in launch.CANDIDATES]
    appointments = {r["observation_session"]: r for r in target["appointments"]}
    samples = {tuple(r["key"]): r for r in wanted
               if int(r["key"][1].split(":")[1]) in launch.CANDIDATES}
    dependency_rows = E.original.doc(expected["ordered_dependencies"])
    dependencies = {tuple(r["key"]): r for r in dependency_rows if tuple(r["key"]) in samples}
    assert len(coordinates) == 4 and len(samples) == len(dependencies) == 16
    request = dict(coordinates=coordinates, appointments=appointments,
                   indexed_first_physical_by_target={str(r["native"]): r["indexed_first_day"]
                                                     for r in coordinates})
    frames, audited = oracle.read_selected(scope, request, native_index, clocks, frame)
    adoption = prior.read(launch.CTL / "PRICE265首次真实验收方法与输入采用_v1.json")
    stc_input, results = {}, []
    for coord in coordinates:
        native, day, seed = (coord[k] for k in ("native", "day", "indexed_first_day"))
        cutoff = datetime.fromisoformat(appointments[day]["score_at"])
        for sid in coord["source_ids"]:
            key = (day, f"SHARADAR:{native}", sid, "outReal")
            derived = oracle.derive(sid, native, day, seed, dates, positions, frames[native],
                                    clocks, cutoff, core)
            sequence = derived.pop("dependencies")
            frozen_leaf = dependencies[key]
            assert sequence == frozen_leaf["ordered_close_role_dependencies"]
            assert plan.digest(sequence) == frozen_leaf["sha256"]
            record = dict(
                key=list(key), reason_labels=coord["reasons"], signal_available_at=cutoff.isoformat(),
                qualification_asof_at=clocks[day].isoformat(), actual_available_at=None,
                actual_published_at=None, dependency_count=len(sequence),
                ordered_dependency_sha256=frozen_leaf["sha256"], seed_boundary_is_ipo=False,
                **derived,
            )
            if sid == plan.STC:
                stc_input[key] = record | {"profile": adoption["method_profiles"]["stc_explicit"]}
            else:
                kind = "finite_sources" if sid == "TALIB::SMA" else "ordinary_recursive"
                results.append(record | {"profile": adoption["method_profiles"][kind]})
    results.extend(prepare_stc.order_and_compute(request, stc_input, dates, clocks, frames, core))
    assert len(results) == 16 and {tuple(r["key"]) for r in results} == samples.keys()
    details = []
    for result in results:
        key = tuple(result["key"])
        reference = samples[key]
        diff = [field for field in set(result) | set(reference)
                if result.get(field) != reference.get(field)]
        assert not diff, (key, diff)
        assert result["state"] == "FINITE"
        details.append(dict(key=key, independent_dependency_sha256=result["ordered_dependency_sha256"],
                            dependencies=result["dependency_count"], full_record_exact=True))
    part_reads = [r for r in plan.LEDGER if r["role"] == "prepared_quote_part"]
    assert len(part_reads) == len(scope["parts"]) == 12
    return dict(
        sample_count=len(results), differences=0, finite_numeric_count=16, rows=details,
        counts_by_native=dict(Counter(r["key"][1] for r in results)), sample_math_is_only_expected_side=True,
        quote_part_reads=len(part_reads), quote_bytes=sum(r["bytes"] for r in part_reads),
        independently_verified_frames=audited, original_archive_opens=0,
        producer_formula_calls=0, original_oracle=[prior.pin(Path(x)) for x in
            (oracle.__file__, plan.__file__, prepare_stc.__file__, oracle.B129, oracle.C89,
             source / "stc_supplement/stc_reference.py")],
    )


def input_readback(ctx):
    from datetime import timedelta
    from io import BytesIO
    import numpy as np

    _, scope, target, prespecified, _, _, _, _ = ctx
    source = prior.PIPE / "validation/price265_2010_44"
    sys.path.insert(0, str(source))
    import oracle
    import plan

    plan.YEAR, plan.BUCKET, plan.END = prior.YEAR, prior.BUCKET, prior.YEAR + "-12-31"
    plan.OPENED, plan.LEDGER = set(), []
    plan.BODY_CAP = scope["prepared_bytes"] + scope["qual_npz"]["bytes"]
    oracle.pa.set_cpu_count(2)
    oracle.pa.set_io_thread_count(2)
    clocks = plan.calendar(scope)
    qualifier = plan.document(scope["qual_index"])
    qref = scope["qual_npz"]
    data, _ = plan.read(qref["path"], qref, role="qualification_mask", cap=24 << 20)
    with np.load(BytesIO(data), allow_pickle=False) as archive:
        ids, days, states = (archive[k] for k in ("native", "date", "state"))
    apps = qualifier["appointments"]
    assert apps == target["appointments"] and states.shape == (len(apps), len(ids))
    assert len(set(map(int, ids))) == len(ids)
    assert days.tolist() == [r["decision_session"] for r in apps]
    assert qualifier["state_codes"] == {"EXCLUDED": 0, "ELIGIBLE": 1, "UNKNOWN": 2}
    assert np.isin(states, [0, 1, 2]).all()
    observed = [r["observation_session"] for r in apps]
    for app in apps:
        clock = clocks[app["observation_session"]]
        assert clock == datetime.fromisoformat(app["quote_ready_at"]) == datetime.fromisoformat(app["qualification_asof_at"])
        assert datetime.fromisoformat(app["score_at"]) == clock + timedelta(seconds=1)
        assert app["actual_available_at"] is app["actual_published_at"] is None
    bucket = np.flatnonzero(ids % 64 == prior.BUCKET)
    projected = {str(int(ids[j])): [observed[i] for i in np.flatnonzero(states[:, j] == 1)]
                 for j in bucket if (states[:, j] == 1).any()}
    assert projected == target["targets"] and E.digest(projected) == target["target_sha256"]

    index = plan.document(scope["native_index"])
    frame = oracle.load_public(oracle.C89, oracle.C89_SHA, "_wave2_full_input_frame_sha")
    first = {str(c["native"]): c["indexed_first_day"] for c in prespecified["samples"]
             if c["native"] in launch.CANDIDATES}
    request = dict(coordinates=[dict(native=n, day=projected[str(n)][-1])
                                for n in launch.CANDIDATES],
                   indexed_first_physical_by_target=first)
    frames, audited = oracle.read_selected(scope, request, index, clocks, frame)
    readiness = {}
    for n in launch.CANDIDATES:
        targets = projected[str(n)]
        frames_for_native = frames[n]
        absent = [day for day in targets if day not in frames_for_native]
        readiness[str(n)] = dict(
            qualified_dates=len(targets), eligible_observation_keys=316*len(targets),
            quote_present_on_qualified_dates=len(targets)-len(absent), missing_quote_dates=absent,
            target_first=targets[0], target_last=targets[-1],
            earliest_proved_physical_observation=min(frames_for_native),
            historic_rows_verified=len(frames_for_native),
            target_dates_with_positive_ready_close=sum(
                frames_for_native[d]["close_purpose_quality_ready"] is True
                and frames_for_native[d]["close_domain_ready"] is True
                for d in targets if d in frames_for_native
            ),
        )
    reads = [r for r in plan.LEDGER if r["role"] == "prepared_quote_part"]
    assert len(reads) == len(scope["parts"]) == 12
    return dict(scope=prior.SCOPE_ID, qualification_projections_differ=0,
                qualified_securities=len(projected), scope_eligible_observation_keys=target["component_keys"],
                exact_price_parts=reads, verified_frames=audited,
                candidates=readiness, production_formula_calls=0, original_archive_opens=0,
                clock="first strictly next XNAS session close model; actual availability unknown")


def cold_partial(ctx):
    _, _, target, _, expected, wanted, owner_binding, _ = ctx
    n = HISTORICAL_NATIVE
    root = launch.SCOPE / "runs" / str(n)
    folder = root / str(n)
    adapter = E.g.bound("adapter", launch.SCOPE)
    annual, entry, wire_book, base, request, spec, _, targets = adapter.basis(n)
    _, codec, _, _ = base.runtime(request)
    book = wire_book(codec)
    coordinate = prior.pin(folder / "coordinate_window.parquet")
    window = codec.Window(codec.table_from_pin(coordinate, "window", 16 << 20))
    binding = prior.read(root / "SCOPE.json")
    assert binding["input"] == owner_binding == request["input_manifest_sha256"]
    assert binding["scope"] == [n] and binding["schedule"] == request["target_sha256"]
    dates = targets[n]
    assert dates == target["targets"][str(n)]
    cat = set(map(tuple, spec["catalog_components"]))
    samples = {tuple(r["key"]): r for r in wanted if r["key"][1] == f"SHARADAR:{n}"}
    deps = {tuple(r["key"]): r["ordered_close_role_dependencies"]
            for r in E.original.doc(expected["ordered_dependencies"]) if tuple(r["key"]) in samples}
    assert len(samples) == len(deps) == 12
    supplemental = prior.PIPE / "validation/price265_2010_44/stc_supplement"
    sys.path.insert(0, str(supplemental))
    from stc_reference import check_result_certificate

    found, covered, evidence = set(), set(), []
    states = Counter()
    commit_paths = sorted(folder.glob("block_*/COMMIT.json"), reverse=True)
    expected_prefix = list(reversed(range(0, len(dates), 4)))[:len(commit_paths)]
    assert len(commit_paths) == 20

    def visit(row):
        key = tuple(row[field] for field in annual.PRODUCER.KEY)
        assert row["actual_available_at"] is row["actual_published_at"] is None
        if key in samples:
            assert key not in found
            annual.MATCH.probe.CHECK.compare_sample(
                row, samples[key], deps[key], tol=expected["tolerance"],
                check_stc=check_result_certificate,
            )
            found.add(key)

    for offset, commit_path in zip(expected_prefix, commit_paths, strict=True):
        commit = prior.read(commit_path)
        slots = dates[offset:offset + 4]
        assert commit_path.parent.name == f"block_{offset:03d}"
        assert commit["binding"] == binding and commit["window"] == coordinate
        assert commit["dates"] == slots and commit["native"] == n and commit["keys"] == len(slots) * 316
        keys, block_states = entry.read_committed(
            codec, commit, commit_path.parent, book, window, absorb=True, visit=visit,
        )
        assert keys == annual.expected_grid(cat, n, slots) and not covered.intersection(slots)
        covered.update(slots)
        states.update(block_states)
        evidence.append(dict(commit=prior.pin(commit_path), members=commit["tables"], dates=slots))
    assert found == {k for k in samples if k[0] in covered} and len(found) == 4
    assert not (root / "READY.json").exists() and not (launch.SCOPE / f"CHECK_{n}.json").exists()
    full_block_count = len(range(0, len(dates), 4))
    segment_001 = E.original.phase(launch.SCOPE, f"{n}_segment001", "compute")
    segment_002 = launch.SCOPE / "native" / f"{n}_segment002"
    assert not (segment_002 / "compute.exit.json").exists()
    assert list(sorted(folder.glob("block_*/COMMIT.json"), reverse=True)) == commit_paths
    assert all(prior.pin(Path(r["commit"]["path"])) == r["commit"] for r in evidence)
    return dict(
        native=n, committed_blocks=len(evidence), cold_decoded_tables=sum(len(e["members"]) for e in evidence),
        full_target_blocks=full_block_count, missing_blocks=full_block_count-len(evidence),
        covered_dates=sorted(covered), missing_dates=sorted(set(dates)-covered),
        component_keys_decoded=sum(states.values()), covered_states=dict(states),
        missing_keys=316*(len(dates)-len(covered)), structure_differences=0,
        checked_numeric_samples=sorted(found),
        uncovered_numeric_samples=sorted(samples.keys()-found),
        numeric_differences=0, sample_target_count=len(samples), compute_001_exit=segment_001,
        compute_002_launch=prior.pin(segment_002/"compute.launch.json"), compute_002_exit="UNKNOWN_NO_WAIT_RECEIPT",
        full_year_accepted=False, formal_credit=0, producer_formula_calls=0, commit_pins=evidence,
    )


if __name__ == "__main__":
    mode, = sys.argv[1:]
    item, ctx = launch.context()
    if mode == "historical":
        output = dict(prior_launch=old_launch(ctx), prior_107907=E.verify_native(item, 107907, ctx),
                      prior_114563=cold_partial(ctx), official_ledger=launch.ledger())
    elif mode == "math":
        output = independent_samples(ctx)
    else:
        assert mode == "inputs"
        output = input_readback(ctx)
    prior.write(launch.WORK / (mode.upper() + "_READBACK.json"), output)
    if mode == "historical":
        p = output["prior_114563"]
        print(f"114563: {p['component_keys_decoded']} keys; {len(p['checked_numeric_samples'])} samples, 0 differences")
    elif mode == "math":
        print(f"{output['sample_count']} independent samples, {output['differences']} differences")
    else:
        print(output["candidates"])
