from pathlib import Path
import sys,json,hashlib,importlib.util
import bridge
H=Path(__file__).resolve().parent;N=H.parent;BOARD=H.parents[2]
def run():
 entry=BOARD/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';old=sys.path[:]
 try:
  sys.path.insert(0,str(entry));sp=importlib.util.spec_from_file_location('_C45_STAGE5',entry/'reader.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);rd=m.Stage5Reader();identity=rd.guard_identity();ap=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';approval=dict(path=str(ap),sha256=hashlib.sha256(ap.read_bytes()).hexdigest());res=[]
  high=json.loads((N/'A_市场66与月窗组件_v8/High52_contract.json').read_text());delta=json.loads((N/'A_剩余18与非close接口_v6/prc_effective_delta.json').read_text());authority=Path(delta['authority']['path']);assert hashlib.sha256(authority.read_bytes()).hexdigest()==delta['authority']['sha256'] and delta['fixed_IDs']==bridge.PLAN['ids'] and delta['field']=='stocks.closeunadj' and delta['endpoint']=='2020-12-31'
  for sid in bridge.PLAN['source_ids']:
   if sid in bridge.PLAN['monthly48']:
    s=bridge.PLAN['monthly48'][sid];role=high['source_role'] if s['group']=='HIGH52' else 'ret' if s['group']=='OSAP16' else 'RI' if s['parameters']['kind']=='RET_RI_RATIO' else 'monthly_total_return';roles=[dict(input=role,binding=high['registered_binding'] if s['group']=='HIGH52' else dict(fields=['stocks.closeadj','stocks.date']))]
   else:roles=bridge.PLAN['economic8'][sid]['role_contract']
   decisions=[]
   for r in roles:
    try:
     q=rd.read_for_use(sid,r['input'],purpose='stage6_numeric_validation',**identity,binding=r.get('binding') or dict(fields=r.get('actual_fields',[])),stage5_approval=approval);decisions.append(dict(role=r['input'],allowed=q.allowed,code=q.code))
    except Exception as e:decisions.append(dict(role=r['input'],allowed=False,code=type(e).__name__+':'+str(e)))
   # Keep old UNKNOWN_ROLE visible; the exact signed nominal delta has its own original3-ID scope.
   signed=None
   if sid=='JKP153:prc':signed=dict(version=delta['version'],fixed_IDs=delta['fixed_IDs'],field=delta['field'],authority=delta['authority'],allowed=True,basis='Original exact signed price_USD delta, not rewriting old registry/UNKNOWN_ROLE')
   res.append(dict(source_id=sid,base_role_decisions=decisions,allowed=all(x['allowed'] for x in decisions) or signed is not None,signed_delta=signed,before_real_body=True))
  out=dict(status='ACTUAL_ROLE_PREFLIGHT_WITH_SIGNED_DELTA_SEPARATE',sources=56,allowed=sum(r['allowed'] for r in res),rows=res,payload_opens=0)
  (H/'role_preflight.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');return out
 finally:sys.path[:]=old
if __name__=='__main__':
 x=run();print('PREFLIGHT',x['sources'],x['allowed'],flush=True)
