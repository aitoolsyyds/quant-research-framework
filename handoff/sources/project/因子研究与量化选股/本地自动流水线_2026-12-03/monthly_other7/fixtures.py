"""Produce independent literal expectations and prepared synthetic inputs."""
from datetime import date, datetime, timedelta, timezone
from common import HERE, SOURCES, VERSION, publish
from supply import frozen_operators
from project import v16_terminal, d74_volume

NAMES = [f"ARTIFICIAL:{i:02d}" for i in range(1, 11)]
OUTPUTS = [NAMES[i-1] for i in [1, 7, 8, 9, 10]]
NULL = ("SOURCE_NULL", None)
HELD = ("HELD", None)


def stamp(d, delta=0):
    return (datetime(d.year, d.month, d.day, 21, tzinfo=timezone.utc) + timedelta(seconds=delta)).isoformat()


def build(target, mode, aggregate):
    year, month = divmod(target, 12)
    period = f"{year:04d}{month+1:02d}"
    nodes = []
    for m in range(target - 37, target + 1):
        y, k = divmod(m, 12)
        mid = f"{y:04d}{k+1:02d}"
        dates = [date(y, k+1, day) for day in [10, 20]]
        ny, nm = divmod(m+1, 12)
        nodes.append(dict(month=mid, sessions=[d.isoformat() for d in dates], close_at=stamp(dates[-1]),
                          input_ready_at=stamp(date(ny, nm+1, 1)), calendar_locator="ARTIFICIAL:calendar:" + mid))
    signal = datetime.fromisoformat(nodes[-1]["input_ready_at"])
    eligibility = (signal + timedelta(seconds=1)).isoformat()
    reference_at = (signal + timedelta(seconds=2 if mode == "late_reference" else 1)).isoformat()
    make = dict(version=VERSION, origin="ARTIFICIAL", snapshot_id="ARTIFICIAL_MOM2",
                calendar_id="ARTIFICIAL_TWO_SESSIONS_PER_MONTH", calendar=nodes,
                schedule=dict(month=period, signal_model_at=eligibility, output_ids=OUTPUTS,
                              eligibility_model_at=eligibility, output_pool_locator="ARTIFICIAL:targets:"+period),
                reference=dict(month=period, members=NAMES, expected_members=NAMES, unknown_candidates=[],
                               known_at=reference_at, complete=True, locator="ARTIFICIAL:reference:"+period),
                cells=[], counts=[])
    for k, native in enumerate(NAMES, 1):
        for index, node in enumerate(nodes):
            mid = node["month"]
            suffix = f"{native}:{mid}"
            if index in (*range(25), *range(31,37)):
                raw = {0: 100, 24: 130-k, 31: 100, 36: 100+k}.get(index,100)
                obs = dict(permaticker=k, month=mid, last_observed_date=node["sessions"][-1],
                           last_observed_closeadj=raw, assumed_available_at=node["input_ready_at"],
                           last_price_is_calendar_final_session=True,
                           endpoint_field_issue_mask=0, endpoint_source_row_id=1000*k+index)
                make["cells"].append(v16_terminal(native, node, obs, complete=True,
                                                  coverage_locator=suffix+":coverage",
                                                  part_sha256="ARTIFICIAL:V16:price"))
            if index >= 32:
                leaves = [dict(date=d, native_security_id=k, volume=0 if k==1 else k*10,
                               assumed_available_at=node["input_ready_at"], available_at=None, published_at=None,
                               source_namespace_id=1, carrier_row_group=index,
                               carrier_physical_ordinal=1000*k+2*index+offset,
                               source_row_id=1000*k+2*index+offset, field_issue_mask=0,
                               part_sha256="ARTIFICIAL:D74:volume")
                          for offset,d in enumerate(node["sessions"])]
                if mode == "confirmed_partial_volume" and k == 9 and index == 37:
                    leaves.pop()
                if mode == "missing_volume" and k == 2 and index == 33:
                    continue
                make["cells"].append(d74_volume(aggregate, native, node, leaves, complete=True,
                                                  coverage_locator=suffix+":census", cutoff=eligibility))
        if native in OUTPUTS:
            low, high = {8: (20, 23), 10: (23, 27)}.get(k, (25, 37))
            make["counts"].append(dict(native=native, month=period, lower=low, upper=high,
                                       model_at=nodes[-2 if k == 9 else -1]["input_ready_at"], locator=native+":observed_count"))
    rev = [("FINITE", 0.0), NULL, NULL, ("FINITE", 1.0), ("FINITE", 1.0)]
    vol = [NULL, NULL, NULL, ("FINITE", 9.0), HELD]
    if mode == "late_reference":
        rev = vol = [HELD] * 5
    if mode == "missing_volume":
        vol = [HELD] * 5
    expected = {
        "period": period, "eligibility": eligibility, "reference": make["reference"]["locator"],
        "ref_count": len(NAMES), "mode": mode,
        "rows": [{"source": s, "native": native, "status": state, "raw": raw}
                 for s, lane in zip(SOURCES, (rev, vol)) for native, (state, raw) in zip(OUTPUTS, lane)],
    }
    return make, expected


def main():
    _, _, reducer = frozen_operators()
    folder = HERE / "synthetic_inputs"
    folder.mkdir()
    for name, year, month, mode in [
        ("base",2010,1,"base"), ("confirmed_partial_volume",2011,4,"confirmed_partial_volume"),
        ("late_reference",2012,5,"late_reference"), ("missing_volume",2013,6,"missing_volume"),
    ]:
        packet, expected = build(year*12 + month-1, mode, reducer.strict_volume)
        publish(folder / (name+".json"), packet)
        publish(folder / (name+"_expected.json"), expected)


if __name__ == "__main__":
    main()
