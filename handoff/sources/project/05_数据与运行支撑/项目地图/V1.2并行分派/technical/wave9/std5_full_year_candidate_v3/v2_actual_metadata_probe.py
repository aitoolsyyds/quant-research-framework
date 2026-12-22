"""Read the matched four actual V2 dates against the old full-year business rows."""
from collections import Counter
from common import *
from native import models


def subset():
    release=read(RELEASE)
    req=read(REQUEST)
    base,_,_=models(release)
    from compact import read_committed
    from wire_book import WireBook
    _,codec,_,_=base.runtime(req)
    dates={r["key"][0] for r in read(V2/"SLICE_EXPECTED.json")["rows"]}
    observations=[]
    for path in (BASELINE,V2/"outputs/native_slice"):
        root=path/str(NATIVE)
        window=codec.Window(codec.table_from_pin(pin(root/"coordinate_window.parquet"),"window",16<<20))
        book=WireBook(codec)
        values={}
        for ref in read(root/"READY.json")["blocks"]:
            member=match(ref)
            cm=read(member)
            def visit(row):
                key=tuple(row[k] for k in FIELDS)
                if key[0] in dates:
                    values[key]=row
            read_committed(codec,cm,member.parent,book,window,absorb=True,visit=visit if dates.intersection(cm["dates"]) else None)
            if len(values)==1264:
                break
        observations.append(values)
    old,new=observations
    need(len(old)==len(new)==1264 and old.keys()==new.keys(),"FOUR_DAYS")
    fields=Counter()
    examples={}
    for key,row in old.items():
        for k in row.keys()|new[key].keys():
            if row.get(k)!=new[key].get(k):
                fields[k]+=1
                examples.setdefault(k,dict(key=key,old=row.get(k),new=new[key].get(k)))
    print(encoded(dict(compared=1264,different_fields=fields,examples=examples)).decode())


if __name__=="__main__":
    subset()
