"""No market rows, numerical routes or original runtime construction."""
import ast,gc,json,tempfile,weakref
from pathlib import Path
from types import FunctionType,MethodType,SimpleNamespace
import observe
ANNUAL=Path(__file__).resolve().parents[2]/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1/annual.py'
def main():
    raw=ANNUAL.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='run')
    ns={};exec(compile(ast.Module(body=[node],type_ignores=[]),str(ANNUAL),'exec'),ns)
    # inspect obtains original source by its real filename; no original module imported.
    with tempfile.TemporaryDirectory() as td:
        monitor=observe.Monitor(Path(td)/'events.jsonl',collect=True)
        bound,counts=observe.bind(ns['run'],monitor)
        assert len(counts)==10 and all(v==1 for v in counts.values())
        class Context:pass
        class Prepared:
            def __init__(self,api):self.api=api;self.context=Context()
        class API:
            def prepare(self):return Prepared(self)
        api=API();monitor.api(api);p=api.prepare();ref=weakref.ref(p)
        assert ref() is p;monitor.event('finite_returned');assert ref() is p
        del p;monitor.event('coordinate_prepared_released');assert ref() is None
        # A genuinely unreachable Context/bound-method cycle is collectible; live aliases must survive.
        class Cyclic:
            def __init__(self):self.get=MethodType(lambda self:1,self)
        cycle=Cyclic();alias=cycle;w=weakref.ref(cycle);del cycle
        monitor.event('recursive_returned');assert w() is alias
        del alias;monitor.event('rows_released');assert w() is None
        # FunctionType closure and API wrapper retain the API, not Prepared/Context results.
        def factory(owner):
            def run():return owner.prepare()
            return run
        original=factory(api);clone=FunctionType(original.__code__,original.__globals__,closure=original.__closure__)
        result=clone();w=weakref.ref(result);del result;monitor.event('finite_returned');assert w() is None
        assert observe.current_rss()>0
        events=[json.loads(x) for x in (Path(td)/'events.jsonl').read_text().splitlines()]
        assert all(isinstance(x['current_process_rss'],int) for x in events)
    print(json.dumps(dict(status='PASS_METADATA_AND_SYNTHETIC_LIFECYCLE_ONLY',sites=counts,market_reads=0,formula_calls=0)))
if __name__=='__main__':main()
