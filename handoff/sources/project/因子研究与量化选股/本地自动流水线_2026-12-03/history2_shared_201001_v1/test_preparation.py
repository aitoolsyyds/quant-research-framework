"""Typed alignment and source-null versus unknown checks before opening prepared data."""
from datetime import date,datetime,timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

from prepare import ORD,FIELDS,Output,aligned,candidate_fields,checks


def main():
    _,_,pilot,service,h,_=checks()
    scope=service.BoundReader(dict(prepared_bytes=0,control_bytes=16<<20))
    core=h.components(pilot,scope.read)
    rows=2
    fs=[pa.array([2,9],type=pa.int64())]
    qs=[fs[0]]
    names=[ORD]
    for field in FIELDS:
        fs.append(pa.array([Decimal('1.2300'),None],type=pa.decimal256(76,18)))
        qs += [pa.array([0,1],type=pa.uint8()),pa.array([0,0],type=pa.uint8())]
        names += [field,"domain__"+field]
    f=pa.Table.from_arrays(fs,names=[ORD,*FIELDS])
    q=pa.Table.from_arrays(qs,names=names)
    k=pa.table({ORD:[2,9]})
    part=dict(ordinal_range=[0,10],rows=2)
    assert aligned((f,q,k),part)==[2,9]
    try:
        aligned((f,q,k.take([1,0])),part)
    except ValueError as err:
        assert str(err)=="aligned original three-lane ordinals"
    else:
        raise AssertionError("order drift passed")
    for i,expected in enumerate(["VALID","SOURCE_MISSING"]):
        actual=candidate_fields(core,dict(state=core.d60.BOUND,fact=f.slice(i,1).to_pylist()[0],quality=q.slice(i,1).to_pylist()[0]))
        assert actual==dict.fromkeys(FIELDS,expected)
    held=candidate_fields(core,dict(state="HELD_SNAPSHOT_CURRENCY_UNBOUND",fact=f.slice(1,1).to_pylist()[0],
                    quality=q.slice(1,1).to_pylist()[0]))
    assert held==dict.fromkeys(FIELDS,"HELD_UNKNOWN")
    with TemporaryDirectory(dir=Path(__file__).resolve().parent) as name:
        o=Output(Path(name))
        o.zipped("evidence.json.gz",dict(held=held,actual_published_at=None,actual_available_at=None))
    assert len(scope.seen)==0
    print("PASS six input checks, no prepared body")

if __name__=="__main__":
    main()
