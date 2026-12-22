"""Artificial local dictionary collisions and unchanged annual math call AST."""
from pathlib import Path
from types import SimpleNamespace
import ast,hashlib,importlib.util,json,sys,tempfile
from assembly import CompactDays
from adapter import bind
H=Path(__file__).resolve().parent;BASE=H.parent.parent;PIPE=BASE/'本地自动流水线_2026-12-03';NUM=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
def main():
 sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));from wire_book import WireBook
 path=NUM/'C_技术265列式有界对照入口_v140/codec.py';sp=importlib.util.spec_from_file_location('_artificial_original_codec',path);c=importlib.util.module_from_spec(sp);sp.loader.exec_module(c)
 annual=PIPE/'technical_adapter/price265_full_native_adapter_v1/annual.py';node=next(x for x in ast.parse(annual.read_text()).body if isinstance(x,ast.FunctionDef)and x.name=='run');ns={};exec(compile(ast.Module(body=[node],type_ignores=[]),str(annual),'exec'),ns);bind(ns['run'])
 checks=1
 import compact
 from firstblock_binding import bind_all_entrypoints
 ns['PRODUCER']=SimpleNamespace(frozen_base=lambda:None)
 check_ns={'read_committed':compact.read_committed};exec('def check_product(): return read_committed',check_ns)
 entry=SimpleNamespace(check_product=check_ns['check_product'],read_committed=compact.read_committed)
 producer,checker,reader=bind_all_entrypoints(SimpleNamespace(run=ns['run']),entry,WireBook,SimpleNamespace())
 assert producer.run.__globals__['read_committed']is reader and checker.check_product()is reader and entry.read_committed is compact.read_committed
 checks+=1
 with tempfile.TemporaryDirectory()as td:
  window=c.Window(c.window({'SHARADAR:1':['a','b','c']}));rows=[]
  for i,day in enumerate(['2024-01-02','2024-01-03']):
   for sid in ['TEST:finite','TEST:null']:
    rows.append(dict(period_id=day,security_id='SHARADAR:1',source_id=sid,component_id='raw',status='FINITE'if sid.endswith('finite')else'SOURCE_NULL',raw=(-0.0 if i==0 else 3)if sid.endswith('finite')else None,dependency_locators=['a','b','b','a']if i==0 else None,source_version='fixture'+str(i),signal_available_at=day+'T20:00:00+00:00',reason_codes=[] if i==0 else ['KNOWN_NULL'],seed_identity={'index':i},certificate={'first_range_branches':[[1],[2]],'second_range_certificates':[[3],[4]]},envelope_test={'day':day}))
  expected={tuple(r[k]for k in c.KEY):(c.fiscal.line(r),c.raw_payload(r))for r in rows}
  asm=CompactDays(c,WireBook(c),window,Path(td)/'spool')
  for day in ['2024-01-03','2024-01-02']:asm.add([r for r in rows if r['period_id']==day])
  merged,digest,keys=asm.finish();book=WireBook(c);book.import_assets(merged['shared'].to_pylist());expanded=book.expand(merged)
  actual={tuple(r[k]for k in c.KEY):(c.fiscal.line(r),c.raw_payload(r))for r in c.decode(expanded,window)}
  assert actual==expected and keys==set(expected);checks+=1
  wanted=hashlib.sha256(b''.join(expected[k][0]for k in sorted(expected))).hexdigest();assert digest==wanted;checks+=1
  assert any(x[1][0]==2 for x in actual.values())and any(x[1][0]==3 for x in actual.values());checks+=1
 print(json.dumps(dict(status='PASS_ARTIFICIAL_LOCAL_ID_COLLISION_RAWBITS_NULL_PATH_AND_CANONICAL',checks=checks,factor_calls=0,real_quote_reads=0)))
if __name__=='__main__':main()
