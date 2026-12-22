"""Read-only canonical artifact inspection. No formula/API/runtime construction."""
from pathlib import Path
from collections import Counter
import importlib.util,json,hashlib,gzip,sys,resource,time
H=Path(__file__).resolve().parent;G=H.parent;V2=G/'technical_recursive77_remaining_queue_v2';SCOPE=V2/'scopes/block_244';DAY='2024-12-24'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):h.update(b);n+=len(b)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_bytes())
def digest(d):return hashlib.sha256(json.dumps(d,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()
def main():
 plan=doc(SCOPE/'PLAN.json');phase=SCOPE/'native'/plan['task'];exit=doc(phase/'compute.exit.json');launch=doc(phase/'compute.launch.json');selection=doc(V2/'ROOT_SELECTION.json');assert selection['release']==pin(V2/'RELEASE.json')and selection['plan']==pin(V2/'PLAN.json')and plan['id']in selection['allowed_blocks'];assert launch['argv']==[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(SCOPE/'recover.py'),'compute',plan['task']]and launch['rss_cap']==1<<30;assert exit['native_exit']==-15 and exit['source']=='OWN_SUBPROCESS_WAIT'and exit['reason']=='RESOURCE_OR_TIME_LIMIT'and exit['pid']==launch['pid']and exit['identity']==launch['identity']
 qa=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_original_metadata_artifact_inspection');entry,compact,base,core,c,catalog,checker,_=qa.metadata_dependencies();events=[json.loads(x)for x in(SCOPE/'SOURCE_EVENTS.jsonl').read_text().splitlines()];saved=[r['source_id']for r in events if r['stage']=='source_saved'];released=[r['source_id']for r in events if r['stage']=='source_released'];assert saved==released==plan['sources'][:69];assert events[-1]['stage']=='operator_enter'and events[-1]['source_id']==plan['sources'][69]=='TALIB::HT_DCPHASE'
 target=doc(Path(plan['targets']['path']));appointment=next(a for a in target['appointments']if a['observation_session']==DAY);expected={(DAY,'SHARADAR:109467',r['source_id'],x)for r in catalog['sources']if r['source_id']in saved for x in r['components']};seen=set();states=Counter();scopes=set();groups=[];compressed=raw_total=0
 files=list((SCOPE/'canonical'/DAY).glob('*.READY.json'));assert len(files)==69
 for path in sorted(files):
  r=doc(path);assert r['producer_success']is False and r['formal_credit']==0 and r['day']==DAY and r['source_id']in saved;assert pin(r['spool']['path'])==r['spool'];canonical=hashlib.sha256();rawbits=hashlib.sha256();groupkeys=set();wirebytes=0;previous=None
  with gzip.open(r['spool']['path'],'rb')as stream:
   for line in stream:
    row=json.loads(line);key=tuple(row[k]for k in c.KEY);assert c.fiscal.line(row)==line and key in expected and key[2]==r['source_id']and key not in seen and(previous is None or previous<key);previous=key;core.validate_rows([row],catalog,{})
    assert row['native_security_id']==109467 and row['source_namespace_id']==1 and row['origin']=='REAL'and row['period_id']==DAY and row['signal_available_at']==appointment['score_at']and row['qualification_asof_at']==appointment['qualification_asof_at'];assert row['actual_available_at']is row['actual_published_at']is None
    scopes.add(row['candidate_scope_sha256']);assert digest(row['candidate_boundary'])==row['candidate_boundary_sha256']
    identity=row['seed_identity']
    if identity is not None:assert digest(identity)==row['seed_identity_sha256']and identity['security_id']=='SHARADAR:109467'and identity['source_id']==row['source_id']
    cert=row['certificate'];binding=None if cert is None else digest(dict(certificate=cert,source_seed_identity_sha256=row['seed_identity_sha256'],candidate_scope_sha256=row['candidate_scope_sha256'],key=(DAY,row['source_id'],row['component_id']),signal_at=row['signal_available_at']));assert binding==row['certificate_binding_sha256']
    canonical.update(line);rawbits.update(c.wire([list(key),row['status'],c.raw_payload(row)]));wirebytes+=len(line);states[row['status']]+=1;seen.add(key);groupkeys.add(key)
  assert groupkeys=={tuple(k)for k in r['keys']}and len(groupkeys)==r['rows']and canonical.hexdigest()==r['canonical']and rawbits.hexdigest()==r['rawbits_digest']and wirebytes==r['wire_bytes'];compressed+=r['spool']['bytes'];raw_total+=wirebytes;groups.append(dict(ready=pin(path),spool=r['spool'],source_id=r['source_id'],keys=r['keys'],rows=r['rows'],wire_bytes=wirebytes,canonical=r['canonical'],rawbits_digest=r['rawbits_digest']))
 assert seen==expected and len(seen)==94 and len(scopes)==1
 out=dict(status='READONLY69_CANONICAL94_STRUCTURE_HASH_CLOCK_SEED_INSPECTION_NOT_NATIVE_OR_FACTOR_PASS',source_release=pin(V2/'RELEASE.json'),source_selection=pin(V2/'ROOT_SELECTION.json'),old_compute_launch=pin(phase/'compute.launch.json'),old_compute_exit=pin(phase/'compute.exit.json'),plan=pin(SCOPE/'PLAN.json'),failed_native_exit=-15,sources=69,keys=94,remaining_sources=plan['sources'][69:],remaining_keys=107-94,candidate_scope_sha256=next(iter(scopes)),states=dict(states),compressed_bytes=compressed,raw_bytes=raw_total,groups=groups,original_numeric_samples=0,all_keys_independent_arithmetic=False,new_factor_calls=0,old_artifacts_changed=False,peak_process_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,formal_credit=0)
 (H/'CANONICAL_INSPECTION.json').write_text(json.dumps(out,indent=2));print(json.dumps({k:v for k,v in out.items()if k not in ['groups','old_compute_launch','old_compute_exit','plan']},ensure_ascii=False))
if __name__=='__main__':main()
