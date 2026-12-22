from pathlib import Path
import sys,json,hashlib,importlib.util
import bridge
H=Path(__file__).resolve().parent;BOARD=H.parents[2];S5=BOARD/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
def run():
 paths=sys.path[:]
 try:
  sys.path.insert(0,str(S5));s=importlib.util.spec_from_file_location('_C44_STAGE5',S5/'reader.py');m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);rd=m.Stage5Reader();identity=rd.guard_identity();p=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';approval=dict(path=str(p),sha256=hashlib.sha256(p.read_bytes()).hexdigest());out=[]
  for sid,r in bridge.PLAN['records'].items():
   roles=r['role_contract'];dec=[]
   if sid in {'TALIB::MAMA','TALIB::HT_DCPHASE','TALIB::HT_SINE','TALIB::HT_TRENDMODE'} and not roles:
    roles=[dict(input='inReal',actual_fields=['stocks.close'],basis='Exact original A_HT_MAMA完整状态_v17/run.py line57, source read only not imported; original accepted guard binding reused explicitly for these four IDs.')]
   for role in roles:
    if not role.get('actual_fields'):continue
    try:
     q=rd.read_for_use(sid,role['input'],purpose='stage6_numeric_validation',**identity,binding=role.get('binding') or dict(fields=role['actual_fields']),stage5_approval=approval);dec.append(dict(role=role['input'],fields=role['actual_fields'],allowed=q.allowed,code=q.code))
    except Exception as e:dec.append(dict(role=role.get('input'),allowed=False,code=type(e).__name__+':'+str(e)))
   if not dec:dec=[dict(allowed=False,code='NO_EXACT_ROLE_BINDING_METADATA')]
   out.append(dict(source_id=sid,allowed=all(d['allowed'] for d in dec),roles=dec,before_payload=True))
  result=dict(status='SOURCE_ROLE_PREFLIGHT_WITH_LOCAL_DISPOSITIONS',source_count=len(out),allowed=sum(x['allowed'] for x in out),decisions=out,identity=identity,Stage5_actual_reader=str(S5/'reader.py'),payload_opens=0)
  (H/'source_role_preflight.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');return result
 finally:sys.path[:]=paths
if __name__=='__main__':
 x=run();print('ROLE_PREFLIGHT',x['source_count'],x['allowed'],flush=True)
