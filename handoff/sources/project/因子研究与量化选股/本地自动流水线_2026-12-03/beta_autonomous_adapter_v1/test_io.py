"""Artificial staged Parquet through the same market and target worker functions."""
from datetime import date,datetime,timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from beta import HERE,math_modules,diff_beta,diff_tail
from common import doc,pin,save
from worker import market,legacy,target


def main():
    frozen=doc(pin(HERE/"scope.json"))
    N,C=math_modules(frozen)
    with TemporaryDirectory(dir=HERE) as folder:
        work=Path(folder)
        d0,d1,d2=map(date.fromisoformat,("2020-12-31","2021-01-04","2021-01-05"))
        z0,z1,z2=[datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc) for d in (d0,d1,d2)]
        ref=datetime(2021,2,1,21,tzinfo=timezone.utc)
        price=[10.,65.]
        rows=[]
        for j,n in enumerate((44,108)):
            rows.append(dict(native=n,day=d1,month="2021-01",closeadj=price[j],issue_mask=0,model_at=z2,
                carrier_ordinal=j+11,prior_day=d0,prior_closeadj=100.,prior_issue_mask=0,prior_model_at=z1,
                prior_carrier_ordinal=j,actual_available_at=None,actual_published_at=None,
                adjacent_XNAS_sessions=True,adjacent_observed_calendar_months=True))
        new=work/"new.parquet"
        pq.write_table(pa.Table.from_pylist(rows),new)
        gap=save(work/"gaps.json",dict(keys=[dict(month="2021-01",native=172)]))
        axis=work/"axis.npz"
        np.savez(axis,periods=np.array(["202101"]),ids=np.array([44,108,172],dtype=np.int64),
                 next_session_eligible=np.packbits(np.ones((1,3),dtype=np.uint8),axis=1,bitorder="little"))
        old=work/"old.parquet"
        pq.write_table(pa.table(dict(permaticker=[44,108],month=["2020-12"]*2,source_observed_month_row=[True]*2,
            monthly_price_index_return_last_observed=[.25,.5],monthly_return_status=[0,0],endpoint_field_issue_mask=[0,0],
            assumed_available_at=[z1,z1],endpoint_typed_bucket_physical_ordinal=[0,1])),old)
        legacy_m=frozen["market_old_months"]
        legacy_clock={m:datetime(2010,2,1,21,tzinfo=timezone.utc) for m in legacy_m}
        legacy_pin=save(work/"old-tail.json",{m:dict(status="FINITE_ARTIFICIAL",value="1",definition_version=N.VERSION,
            actual_available_at=None,actual_published_at=None,reference_assumed_at=legacy_clock[m].isoformat()) for m in legacy_m})
        scope=dict(project_version=N.VERSION,market_inputs={"2021-01":dict(expected_rows=2,parts=[dict(bucket=44,ref=pin(new))])},
            target_axis=pin(axis),target_counts={"44":{"2021-01":3}},older_monthly={"44":pin(old)},new_monthly={"44":pin(new)},
            market_new_months=["2021-01"],market_old_months=legacy_m,old_tail=[dict(values=legacy_pin,months=legacy_m)],gaps=gap)
        context=({d0:0,d1:1,d2:2},{d0:z1,d1:z2},
                 {**legacy_clock,"2021-01":ref},{"2021-01":ref})
        x,probe=market(scope,context,N,C,"2021-01",False)
        e,ind=market(scope,context,N,C,"2021-01",True)
        assert not diff_tail(e,x) and x["population_classes"]==2 and probe==ind and probe["opens"]==1
        old_refs,open_old=legacy(scope,context)
        assert len(old_refs)==277 and open_old["opens"]==1
        m={"2021-01":x,**old_refs}
        actual,transfer=target(scope,context,N,C,44,["2021-01"],m)
        expected,verify=target(scope,context,N,C,44,["2021-01"],m,True)
        assert transfer==verify and transfer["opens"]==2 and len(actual)==3
        assert all(not diff_beta(e,a) for e,a in zip(expected,actual,strict=True))
        assert actual[-1]["permaticker"]==172 and actual[-1]["value"] is None
        assert actual[-1]["status"]=="HELD_NO_OBSERVED_TARGET_MONTH_IN_CARRIER"
    print(json.dumps(dict(status="PASS_ARTIFICIAL_STAGED_IO_MARKET_AND_TARGET",market_rows=2,
       targets=3,held_target_gaps=1,legacy_month_value_passthrough=277,real_payload_opens=0,
       old_reference_recalculation=0),ensure_ascii=False))

if __name__=="__main__":
    main()
