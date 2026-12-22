"""Synthetic exact-open, field quality and seam checks before the paid local read."""
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from prepare import COLUMNS, context, grouped_geometry, quality, attach_prior
from narrow_quote import read_quote

def main():
    _,_,core,_,_,_,_,_=context()
    d0,d1,d2=map(date.fromisoformat,("2020-12-31","2021-01-04","2021-01-05"))
    clock=[datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc) for d in (d0,d1,d2)]
    assert quality(103.,0,d0,clock[1],[d0,d1,d2],clock)==("VALID_CLOSEADJ","EXACT_NEXT_XNAS_CLOSE",0)
    assert quality(None,0,d0,clock[1],[d0,d1,d2],clock)[0]=="EXPLICIT_PRICE_NULL"
    assert quality(None,None,d0,None,[d0,d1,d2],clock)[:2]==("UNKNOWN_MASK","UNKNOWN_MODEL_CLOCK")
    assert quality(80.,800,d0,clock[2],[d0,d1,d2],clock)[:2]==("CLOSEADJ_QUALITY","CLOCK_MISMATCH")
    assert grouped_geometry([8,72],[d0,d1],{8})=={8:(1,d0,d0)}
    sample=[dict(permaticker=72,date=d1,carrier_ordinal=1,session_ordinal=1,scope="PROVIDER_ONLY_IN_HISTORICAL_RANGE",endpoint_state="USABLE_CLOSEADJ_ENDPOINT"),
            dict(permaticker=72,date=d0,carrier_ordinal=2,session_ordinal=0,scope="PROVIDER_ONLY_IN_HISTORICAL_RANGE",endpoint_state="USABLE_CLOSEADJ_ENDPOINT")]
    output,classes,counts,_=attach_prior(sample)
    assert output[1]["prior_ordinal"]==2 and output[1]["prior_is_adjacent_session"] and counts["EXTENSION_CLASS_WITH_OWN_PRE_2021"]==1
    assert classes[0]["prior_date"]=="2020-12-31"
    with TemporaryDirectory(dir=Path(__file__).resolve().parent) as where:
        path=Path(where)/"sample.parquet"
        source_table=pa.table(dict(permaticker=[72,72],date=[d0,d1],closeadj=[22.,26.],field_issue_mask=[0,0],
                                   available_at=clock[1:],source_row_id=[5,6],untouched=[True,True]))
        pq.write_table(source_table,path,row_group_size=1)
        st=path.stat()
        source=dict(path=str(path),bytes=st.st_size,mtime_ns=st.st_mtime_ns,row_groups=2,rows=2)
        data=path.read_bytes()
        n=int.from_bytes(data[-8:-4],"little")
        footer=dict(start=len(data)-8-n,bytes=n,sha256=sha256(data[-n-8:-8]).hexdigest())
        meta=pq.read_metadata(path)
        groups=[]
        want={(0,4):sha256(data[:4]).hexdigest(),(len(data)-8,8):sha256(data[-8:]).hexdigest(),
              (footer["start"],n):footer["sha256"]}
        for j in range(2):
            rg=meta.row_group(j)
            by={rg.column(i).path_in_schema:rg.column(i) for i in range(rg.num_columns)}
            chunks={}
            for k in COLUMNS:
                c=by[k]
                start=min(x for x in [c.dictionary_page_offset,c.data_page_offset] if x is not None)
                length=c.total_compressed_size
                chunks[k]=[start,start+length]
                want[start,length]=sha256(data[start:start+length]).hexdigest()
            groups.append(dict(rg=j,rows=1,chunks=chunks))
        ledger=[]
        exact_bytes=sum(hi-lo for g in groups for lo,hi in g["chunks"].values())
        decoded=[t for _,t in read_quote(core,source,footer,groups,COLUMNS,exact_bytes,ledger.append,want)]
        assert pa.concat_tables(decoded).equals(source_table.select(COLUMNS))
        assert len([e for e in ledger if e["phase"]=="pages"])==12 and sum(e["phase"]=="open" for e in ledger)==1
    print("PASS artificial exact chunks and independent seam")

if __name__=="__main__":
    main()
