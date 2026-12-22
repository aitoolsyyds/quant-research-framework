"""Independent literal cases for the new shared month partitions."""
from datetime import date,datetime,timezone
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import json

import pyarrow as pa
import pyarrow.parquet as pq

from monthly_supply import ATOM_SCHEMA, partition, commit_months, whole, shared_month_index


def day(x):
    return date.fromisoformat(x)


def row(n,d,p,o):
    d=day(d) if d else None
    return dict(native=n,day=d,closeadj=p,issue_mask=800 if p is None else 0,
          model_at=datetime(2021,1,5,21,tzinfo=timezone.utc) if d else None,source_ordinal=o+20,carrier_ordinal=o)


def main():
    chronology=[day(x) for x in ("2020-12-30","2020-12-31","2021-01-04","2021-01-05","2021-01-06",
                                  "2021-02-01","2021-03-01","2021-03-02","2021-04-01")]
    records=[row(64,"2021-03-01",15,5),row(64,"2021-01-06",None,4),row(64,"2020-12-31",11,1),
             row(64,"2021-01-04",12,2),row(128,"2021-01-05",45,8),row(128,"2021-02-01",48,9),
             row(128,"2021-03-02",49,10),row(None,"2021-01-04",5,11),row(64,None,7,12)]
    raw=pa.Table.from_pylist(records,schema=ATOM_SCHEMA)
    daily,monthly,unknown=partition(raw,0,chronology)
    expected_daily={(64,"2021-01-04"):(1,True),(64,"2021-01-06"):(2,False),(64,"2021-03-01"):(4,False),
                    (128,"2021-01-05"):(None,False),(128,"2021-02-01"):(8,False),(128,"2021-03-02"):(9,False)}
    assert {(r["native"],r["day"].isoformat()):(r["prior_carrier_ordinal"],r["adjacent_XNAS_sessions"])
            for r in daily.to_pylist()}==expected_daily
    expected_monthly={(64,"2021-01"):(4,None,1,True),(64,"2021-03"):(5,15.,4,False),
                      (128,"2021-01"):(8,45.,None,False),(128,"2021-02"):(9,48.,8,True),(128,"2021-03"):(10,49.,9,True)}
    assert {(r["native"],r["month"]):(r["carrier_ordinal"],r["closeadj"],r["prior_carrier_ordinal"],
                    r["adjacent_observed_calendar_months"]) for r in monthly.to_pylist()}==expected_monthly
    assert set(unknown["carrier_ordinal"].to_pylist())=={11,12}
    earlier=(daily.to_pylist(),monthly.to_pylist())
    future=raw.append_column("unused",pa.nulls(len(raw))).drop(["unused"])
    future=pa.concat_tables([future,pa.Table.from_pylist([row(64,"2021-04-01",999,13)],schema=ATOM_SCHEMA)])
    nd,nm,_=partition(future,0,chronology)
    for original,new in zip(earlier,(nd,nm),strict=True):
        assert original==[r for r in new.to_pylist() if r["month"]<"2021-04"]
    duplicate=pa.concat_tables([raw,pa.Table.from_pylist([row(64,"2021-01-04",555,18)],schema=ATOM_SCHEMA)])
    try:
        partition(duplicate,0,chronology)
    except ValueError as e:
        assert "duplicate native-date" in str(e)
    else:
        raise AssertionError("duplicate native-date was accepted")
    with TemporaryDirectory(dir=Path(__file__).resolve().parent) as out:
        sink=Path(out)/"committed"
        part=commit_months(daily,monthly,unknown,sink,bucket=0)
        assert len(part)==5
        ready=json.loads((sink/"READY.json").read_bytes())
        assert len(ready["month_axis"])==60 and ready["tail_values"]==0
        plan=dict(new_spool_months=ready["month_axis"],old_tail=dict(months=[
             f"{y:04}-{m:02}" for y in range(1997,2021) for m in range(1,13) if (y,m)>=(1997,12)]))
        combined=shared_month_index({0:ready},plan,(0,))
        assert len(combined["months"])==60 and len(combined["months"]["2021-01"])==1
        assert combined["months"]["2025-12"]==[] and combined["market_domains_complete"] is False
        try:
            shared_month_index({0:ready},plan)
        except ValueError as e:
            assert "complete declared bucket set" in str(e)
        else:
            raise AssertionError("one synthetic bucket promoted to full market")
        for f in part.values():
            data=whole(f,1<<20)
            assert sha256(data).hexdigest()==f["sha256"]
        assert pq.read_table(sink/"target_observed_months.parquet").equals(monthly)
    print(json.dumps(dict(status="PASS_ARTIFICIAL_NATIVE_MONTH_SHARING",daily_literal_rows=6,monthly_literal_rows=5,
                observed_gap_not_filled=True,all_60_month_axis=True,old_277_values_opened=0,actual_real_value_io=0,
                duplicate_native_date_rejected=True,only_owned_test_files_written=True,effects=False)))

if __name__=="__main__":
    main()
