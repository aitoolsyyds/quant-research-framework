"""Read-only native-chain and all committed-file hash closure; no formula/ledger."""
from pathlib import Path
from collections import Counter
import json,hashlib,sys,os
H=Path(__file__).resolve().parent;G=H.parent;E=G/'technical_110110_2024_execution_v1';O=G/'technical_ns2_production_candidate_v3/scopes/bucket_30/2024/ns1';OUT=O/'runs/110110';PY=G.parents[1]/'.venv-qlib/bin/python'
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
PINS={}
def pin(p):
 p=Path(p);h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):h.update(b);n+=len(b)
 r=dict(path=str(p.resolve()),bytes=n,sha256=h.hexdigest());PINS[r['path']]=r;return r
def checked(r):assert pin(r['path'])==r,'HASH_OR_BYTES_DRIFT';return Path(r['path'])
def doc(p):pin(p);return json.loads(Path(p).read_text())
def phase(task,kind):
 d=O/'native'/task;l=doc(d/(kind+'.launch.json'));e=doc(d/(kind+'.exit.json'))
 assert l['argv']==[str(PY),'-B','-u',str(O/'recover.py'),kind,task] and l['rss_cap']==1<<30 and e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid'] and e['identity']==l['identity'] and e['peak_sampled_rss']<=1<<30 and e['seconds']<=7200
 now=process_identity(e['pid']);assert now is None or list(now)!=e['identity'],'ORIGINAL_INSTANCE_STILL_LIVE'
 return dict(task=task,kind=kind,launch=pin(d/(kind+'.launch.json')),exit=pin(d/(kind+'.exit.json')),pid=e['pid'],seconds=e['seconds'],peak_sampled_rss=e['peak_sampled_rss'],original_instance_ended=True)
def main():
 terminal=doc(E/'TERMINAL.json');assert terminal['native']==110110 and terminal['year']=='2024' and terminal['bucket']==30 and terminal['keys']==79632 and terminal['original_numeric_samples']==0
 cli=doc(E/'EXIT.json');launch=doc(E/'LAUNCH.json');assert cli['pid']==launch['pid'] and cli['identity']==launch['identity'] and cli['source']=='OWN_SUBPROCESS_WAIT'and cli['native_exit']==0 and cli['argv']==launch['argv']==[str(PY),'-B','-u',str(G/'technical_ns2_production_candidate_v3/run.py'),'native','30','2024','ns1','110110']
 assert pin(O/'PRODUCTION_RELEASE.json')==launch['original_production_release']
 for r in doc(E/'RELEASE.json')['pins']:checked(r)
 for r in doc(O/'PRODUCTION_RELEASE.json')['pins']:checked(r)
 req=doc(O/'requests/110110.json');targets=doc(O/'TARGETS.json')['targets']['110110'];expected=doc(O/'EXPECTED_READY.json');assert not[x for x in expected['expected_rows']+expected['stc_expected_rows']if x['key'][1]=='SHARADAR:110110']
 assert req['rss_cap']==1<<30 and req['threads']==2 and req['chunk_days']==4 and req['output_cap']==256<<20
 binding=doc(OUT/'SCOPE.json');assert binding['scope']==[110110] and binding['schedule']==req['target_sha256'] and binding['input']==req['input_manifest_sha256'] and binding['chunk_days']==4
 ready=doc(OUT/'READY.json');assert ready['keys']==79632 and ready['binding']==binding and len(ready['natives'])==1;nr=doc(checked(ready['natives'][0]));assert nr['keys']==79632 and nr['binding']==binding
 folder=OUT/'110110';commits=[];states=Counter();dates=[];table_count=0;table_bytes=0;window=None
 for off in reversed(range(0,len(targets),4)):
  dest=folder/f'block_{off:03d}';cm=doc(dest/'COMMIT.json');assert cm['binding']==binding and cm['native']==110110 and cm['dates']==targets[off:off+4] and cm['keys']==316*len(cm['dates']) and set(cm['tables'])=={'facts','clock','contract','envelope','evidence_refs','path_refs','shared'}
  if window is None:window=cm['window'];assert Path(window['path'])==folder/'coordinate_window.parquet';checked(window)
  assert cm['window']==window
  for kind,r in cm['tables'].items():assert Path(r['path'])==dest/(kind+'.parquet');checked(r);table_count+=1;table_bytes+=r['bytes']
  assert sum(cm['states'].values())==cm['keys'];states.update(cm['states']);dates+=cm['dates'];commits.append(pin(dest/'COMMIT.json'))
 assert sorted(dates)==targets and len(dates)==len(set(dates))==252 and sum(states.values())==79632 and len(commits)==63 and table_count==441
 assert{json.dumps(r,sort_keys=True)for r in nr['blocks']}=={json.dumps(r,sort_keys=True)for r in commits}and nr['states']==ready['states']==dict(states)
 check=doc(O/'CHECK_110110.json');assert check['native']==110110 and check['status']=='2024_BUCKET30_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED' and check['ready']==pin(OUT/'READY.json') and check['expected']==pin(O/'EXPECTED_READY.json') and check['all_keys_independent_arithmetic']is False
 assert check['counts']['structure']==dict(mode='full',checked=79632,expected=79632,differences=0)and check['counts']['numeric']==dict(mode='prespecified_sample',checked=0,expected=0,differences=0)
 phases=[]
 for segment in range(1,7):
  task=f'110110_segment{segment:03d}';phases.append(phase(task,'compute'));r=doc(O/'segments'/(task+'.json'));assert r['pid']==phases[-1]['pid'] and r['native']==110110 and 0<r['result']['published']<=12
 phases.append(phase('110110','check'));total=sum(p.stat().st_size for p in OUT.rglob('*')if p.is_file());assert total<=256<<20
 result=dict(status='INDEPENDENT_HASH_AND_REAL_NATIVE_FULL_STRUCTURE_READBACK_ZERO_ORIGINAL_GOLD_NOT_ROOT_ADOPTION',pid=os.getpid(),native=110110,bucket=30,year='2024',keys=79632,blocks=63,states=dict(states),table_files=table_count,table_bytes=table_bytes,whole_year_bytes=total,whole_year_output_cap=req['output_cap'],original_numeric_samples=0,all_keys_independent_arithmetic=False,phases=phases,original_full_check=pin(O/'CHECK_110110.json'),window=window,source_terminal=pin(E/'TERMINAL.json'),file_pins=list(PINS.values()),scope60_samples_completed=False,new_formula_calls=0,new_table_decode_calls=0,formal_credit=0)
 with(H/'RESULT.json').open('x')as f:json.dump(result,f,indent=2);f.write('\n')
 print(json.dumps({k:v for k,v in result.items()if k not in ['phases','file_pins']},ensure_ascii=False))
if __name__=='__main__':main()
