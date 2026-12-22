"""Compare the canonical storage operations directly on owned artificial assets."""
from pathlib import Path
import json,sys
from types import SimpleNamespace

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/"technical_adapter/price265_full_native_adapter_v1"))
from compact import Book
from wire_book import WireBook

def wire(o):return json.dumps(o,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()

old,new=Book(SimpleNamespace(wire=wire)),WireBook(SimpleNamespace(wire=wire))
checks=0
updates=[
 ("path",[[5,8],[15,6]]),("path",[[5,8],[15,4]]),("path",[[5,8]]),
 ("path",[[5,9],[15,6]]),("path",[[5,9],[30,6]]),("path",[]),
 ("first_range_branches",[[1,"Q1"],[2,{"x":-0.0}],[3,None]]),
 ("first_range_branches",[[1,"Q1"],[2,{"x":-0.0}]]),
 ("first_range_branches",[[1,"Q1"],[2,{"x":0.0}]]),
 ("second_range_certificates",[{"lo":"1/4","hi":"1/3","note":None}]),
]
for k,x in updates:
    a,b=old.prefix(k,x),new.prefix(k,x)
    assert a==b and old.pending==new.pending
    assert wire(old.restore(a,k))==wire(new.restore(b,k))==wire(x)
    checks+=3
seed=(old.add("seed",{"field":"Close","params":{"a":10}}),new.add("seed",{"field":"Close","params":{"a":10}}))
assert seed[0]==seed[1] and wire(old.get(seed[0],"seed"))==wire(new.get(seed[1],"seed"))
restored=WireBook(SimpleNamespace(wire=wire))
restored.import_assets(old.pending)
for k,x in updates:
    assert restored.prefix(k,x)==old.prefix(k,x)
    checks+=1
for i in range(20):
    ref=new.add("seed",{"index":i})
    assert new.get(ref,"seed")=={"index":i}
assert len(new.recent)<=new.CACHE_ITEMS_LIMIT and new.recent_bytes<=new.CACHE_WIRE_LIMIT
with open("PUBLIC_TEST.json","x") as f:json.dump(dict(passed=checks+22,real_inputs=0,effects=False),f)
