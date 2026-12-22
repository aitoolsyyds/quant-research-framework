"""Original cold structural check plus independent STD arithmetic and exact business-row deltas."""
from decimal import Decimal, localcontext
from importlib.util import module_from_spec, spec_from_file_location
from struct import pack

from common import *


def cold_check(base, checker, req, output, days):
    frozen = read(ORIGINAL / "EXPECTED_READY.json")
    path = PIPE / "validation/price265_2010_44/stc_supplement/stc_reference.py"
    spec = spec_from_file_location("_year_original_stc", path)
    stc = module_from_spec(spec)
    spec.loader.exec_module(stc)
    return checker.check_product(base, req, read(ORIGINAL / "PRESPECIFIED_READY.json"), frozen,
                                 frozen["stc_expected_rows"], stc, {NATIVE: days}, output)


def same_binary(a, b):
    return type(a) is type(b) and (pack(">d", a) == pack(">d", b) if isinstance(a, float) else a == b)


def deltas(base, req, out, release, days):
    from compact import read_committed
    from wire_book import WireBook

    expectation = read(EXPECTED)
    need(expectation["request"] == pin(REQUEST) and expectation["dates"] == len(days)
         and expectation["tolerance"] == TOL and expectation["source"] == release["frozen_frame"]["data"],
         "PRESPECIFIED_YEAR_EXPECTATIONS")
    expected = {tuple(row["key"]): Decimal(row["decimal"]) for row in expectation["rows"]}
    need(expected.keys() == {(d, SECURITY, *STD) for d in days}, "PRESPECIFIED_FULL_STD_AXIS")
    _, codec, _, _ = base.runtime(req)
    baseline = read(match(release["original_ready"]))
    candidate = read(out / "READY.json")
    editions = (baseline, candidate)
    roots = (BASELINE / str(NATIVE), out / str(NATIVE))
    infos = [read(match(model["natives"][0])) for model in editions]
    need(baseline["states"] == candidate["states"] and all(len(info["blocks"]) == 63 for info in infos),
         "SAME_COMPACT_GRID_AND_STATES")
    coords = [pin(root / "coordinate_window.parquet") for root in roots]
    need(coords[0]["sha256"] == coords[1]["sha256"], "FROZEN_SOURCE_COORDINATES")
    windows = [codec.Window(codec.table_from_pin(member, "window", 16 << 20)) for member in coords]
    books = [WireBook(codec), WireBook(codec)]
    changed = {}
    sampled = set()
    nrows = 0
    max_error = Decimal(0)
    with localcontext() as context:
        context.prec = 70
        tolerance = Decimal("1e-12")
        for j, refs in enumerate(zip(*(info["blocks"] for info in infos), strict=True)):
            commits = []
            folders = []
            for i, ref in enumerate(refs):
                commit_file = match(ref)
                commit = read(commit_file)
                need(commit_file.parent.parent == roots[i] and commit["binding"] == editions[i]["binding"],
                     "EXACT_COMMIT_OWNERSHIP")
                commits.append(commit)
                folders.append(commit_file.parent)
            a,b=commits
            need(a["tables"] == release["original_compact_files"][j] and
                 all(a[k] == b[k] for k in ("keys","native","dates","states")), "EXACT_BLOCK_KEY_AND_STATUS")
            original = {}

            def remember(row):
                key = tuple(row[k] for k in FIELDS)
                original[key] = (digest({k:v for k,v in row.items() if k!="raw"}), "raw" in row, row.get("raw"))

            def compare(new):
                nonlocal nrows,max_error
                key = tuple(new[k] for k in FIELDS)
                old_meta, old_has_value, old = original.pop(key)
                value = new.get("raw")
                need(old_meta==digest({k:v for k,v in new.items() if k!="raw"}) and old_has_value==("raw" in new),
                     "BUSINESS_FIELDS_OR_CLOCK " + repr(key))
                if key in expected:
                    need(key not in sampled and new["status"]=="FINITE" and isinstance(value,float),
                         "STD_FINITE_UNIQUE " + repr(key))
                    error = abs(Decimal.from_float(value) - expected[key])
                    need(error<=tolerance+tolerance*abs(expected[key]), "STD_FIXED_TOLERANCE " + repr(key))
                    max_error=max(max_error,error)
                    sampled.add(key)
                if not same_binary(old,value):
                    need(key in expected and key[0] in release["expected_numeric_changes"],
                         "UNEXPECTED_RAW_DELTA " + repr(key))
                    approved=release["expected_numeric_changes"][key[0]]
                    need(same_binary(old,approved["old"]) and same_binary(value,approved["new"]),
                         "EXACT_EXPECTED_RAW_DELTA " + repr(key))
                    changed[key[0]]=dict(old=old,new=value)
                nrows+=1

            for i,visitor in enumerate((remember,compare)):
                read_committed(codec,commits[i],folders[i],books[i],windows[i],absorb=True,visit=visitor)
            need(not original,"BASELINE_KEY_MISSING_FROM_CANDIDATE")
    need(nrows == 79632 and sampled == expected.keys() and changed == release["expected_numeric_changes"],
         "EXACT_YEAR_DELTA_AND_COVERAGE")
    return dict(mode="prespecified_sample", checked=len(sampled), expected=len(expected), differences=0), dict(
        full_decoded_rows=nrows, identical_raw_values=nrows-len(changed), exact_raw_changes=changed,
        non_raw_fields_equal=nrows, maximum_decimal_difference=str(max_error), independently_checked_std=len(sampled))


def check(base, checker, req, out, release, days):
    coverage = cold_check(base, checker, req, out, days)
    need(coverage["numeric"] == dict(mode="prespecified_sample",checked=0,expected=0,differences=0),
         "ORIGINAL_FIXED_SAMPLE_SCOPE_MUST_BE_EMPTY")
    coverage["numeric"], summary = deltas(base, req, out, release, days)
    return coverage, summary
