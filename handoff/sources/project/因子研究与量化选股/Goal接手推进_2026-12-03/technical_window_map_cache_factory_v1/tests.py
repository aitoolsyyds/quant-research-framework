"""Small fake tables + exact original Window AST, no oldbench import or realpayload."""
from pathlib import Path
from types import SimpleNamespace
import ast,json
from factory import CodecProxy
from pilot_adapter import AnnualProxy,bind_adapter
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265列式有界对照入口_v140/codec.py';node=next(n for n in ast.parse(SOURCE.read_text()).body if isinstance(n,ast.ClassDef)and n.name=='Window')
def need(x,m):
 if not x:raise ValueError(m)
schema=SimpleNamespace(equals=lambda other:True);ns=dict(need=need,SCHEMAS={'window':schema});exec(compile(ast.Module(body=[node],type_ignores=[]),'exact_original_window_AST','exec'),ns);original=SimpleNamespace(Window=ns['Window'],need=need);proxy=CodecProxy(original);table=SimpleNamespace(schema=schema,nbytes=20,to_pylist=lambda:[dict(security_id='SHARADAR:1',locator='L1'),dict(security_id='SHARADAR:2',locator='NS2:L2')]);w=proxy.Window(table)
def reject(fn):
 try:fn()
 except(ValueError,TypeError,AttributeError):return
 raise AssertionError('MUTATION_OR_NATIVE_GUARD_MUST_REJECT')
w.expand('SHARADAR:1',[0],[1])
for name in ['coordinates','ids','_sealed']:reject(lambda name=name:delattr(w,name));reject(lambda name=name:setattr(w,name,{}))
reject(lambda:w.expand('SHARADAR:2',[0],[1]));reject(lambda:w.expand('SHARADAR:1',[False],[1]));reject(lambda:w.expand('SHARADAR:1',[0],[]));reject(lambda:w.spans('SHARADAR:1',['MISSING']))
x=w.expand('SHARADAR:1',[0],[1]);x[0]='BAD';assert w.expand('SHARADAR:1',[0],[1])==['L1']
for n in range(1,145):w.spans('SHARADAR:1',['L1']*n)
assert len(w.cache)<=128 and w.cache_bytes<=4<<20 and w.max_cache_bytes<=4<<20
# Private runtime facade must retain function keyword defaults and leave source modules untouched.
base=SimpleNamespace(runtime=lambda req:('batch',original,'rt','frame'));producer=SimpleNamespace(frozen_base=lambda:base)
def fake_run(req,out,*,appointments,targets,stop_after=None,reference=None):
 batch,codec,rt,frame=PRODUCER.frozen_base().runtime(req)
 return dict(window=codec.Window,rt=rt,book=Book,stop=stop_after,reference=reference)
PRODUCER=producer;Book='original_book';annual=SimpleNamespace(run=fake_run,PRODUCER=producer,Book='original_book');private=AnnualProxy(annual);private.Book='wirebook';r=private.run({},'OUT',appointments=[],targets={});assert r['window']is not original.Window and r['book']=='wirebook'and r['reference']is None and r['stop']is None;assert annual.Book=='original_book'and annual.PRODUCER is producer and original.Window is ns['Window']
print(json.dumps(dict(status='PURE_FACTORY_SEAL_DELETE_RETURN_ALIAS_LRU_AND_PRIVATE_RUNTIME_KWDEFAULT_FIXTURES_PASSED',factor_calls=0,new_quote_reads=0,benchmark_runs=0,effects=False)))
