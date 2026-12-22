"""Read existing receipts and payloads; never re-execute factor or oracle math."""
from pathlib import Path
import json,gzip,hashlib,collections,importlib.util
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;PIPE=BASE.parent/'本地自动流水线_2026-12-03';inventory=json.loads((HERE/'INVENTORY.json').read_bytes());events=[json.loads(line) for line in (PIPE/'history2_rolling_batches_v1/NATIVE.jsonl').read_bytes().splitlines()]
s=importlib.util.spec_from_file_location('_lossless_history_wire',PIPE/'history2_checkpoint_runtime_v2/typed.py');typed=importlib.util.module_from_spec(s);s.loader.exec_module(typed)
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(p):return json.loads(p.read_bytes())
def payload(p,r):
 actual=pin(p);assert actual['bytes']==r['bytes'] and actual['sha256']==r['sha256'],('PAYLOAD_DRIFT',str(p));b=p.read_bytes();return typed.unpack(json.loads(gzip.decompress(b) if p.suffix=='.gz' else b)),actual
native_by_root={};records=[]
def native(root):
 if str(root) in native_by_root:return native_by_root[str(root)]
 refs=[];made=doc(root/'COMPUTE_COMMIT.json');expected=doc(root/'EXPECTED_READY.json');checked=doc(root/'COMPARISON_READY.json')
 if root.is_relative_to(PIPE/'history2_rolling_batches_v1'):
  months=sorted(checked['report'])
  for phase,pid in [('expected',expected['pid']),('compute',made['pid']),('check',checked['pid'])]:
   matches=[e for e in events if e.get('pid')==pid and e.get('stage')==[phase,*months]];assert len(matches)==1 and matches[0]['exit']==0,(str(root),phase,pid);refs.append(dict(source='ORIGINAL_NATIVE_JSONL',event=matches[0],ledger=pin(PIPE/'history2_rolling_batches_v1/NATIVE.jsonl')))
 elif root==PIPE/'history2_first_followup_preparation_v1/real_wave_calc_v1':
  n=doc(root/'NATIVE.json')
  for phase,pid in [('expected',expected['pid']),('compute',made['pid']),('check',checked['pid'])]:assert any(e['phase']==phase and e['pid']==pid and e['exit']==0 for e in n['phases'])
  refs=[pin(root/'NATIVE.json')]
 else:
  if root==BASE/'history2_recovery_201903_201906/calculation':nr=root.parent/'native/201903_201906';phases=[('compute',made['pid']),('check',checked['pid'])]
  else:nr=root.parents[2]/'native'/root.parent.name;phases=[('expected',expected['pid']),('compute',made['pid']),('check',checked['pid'])]
  for phase,pid in phases:
   e=doc(nr/(phase+'.exit.json'));l=doc(nr/(phase+'.launch.json'));assert e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid']==pid and e['identity']==l['identity'];refs.extend([pin(nr/(phase+'.launch.json')),pin(nr/(phase+'.exit.json'))])
 native_by_root[str(root)]=refs;return refs
for month,record in sorted(inventory['records'].items()):
 root=Path(record['root']);pins=[];refs=[]
 if record['kind']=='FIRST_TYPED_CHECKPOINT':
  for phase in ['compute','check']:
   e=doc(root/phase/'attempts/1.json');assert e['exit']==e['shell_exit']==0 and e['state']=='EXITED' and e['classification']=='COMMITTED';refs.append(pin(root/phase/'attempts/1.json'))
  old=PIPE/'history2_checkpoint_runtime_v1/real_201001_v1';e=doc(old/'expected/attempts/1.json');assert e['exit']==0 and e['state']=='EXITED';refs.append(pin(old/'expected/attempts/1.json'))
  for phase in ['compute','expected','check']:
   commit=doc(root/phase/'COMMIT.json');assert commit['outcome']=='COMPLETE';pins.append(pin(root/phase/'COMMIT.json'))
   payload_root=Path(commit['reused_from']) if phase=='expected' and 'reused_from' in commit else root/phase
   if phase=='expected' and 'reused_from' in commit:assert payload_root==old/'expected'
   for name,ref in commit['members'].items():_,actual=payload(payload_root/name,ref);pins.append(actual)
  made=doc(root/'compute/COMMIT.json');expected=doc(root/'expected/COMMIT.json');rows,_=payload(root/'compute/work_01/rows.typed.json',made['members']['work_01/rows.typed.json']);samples,_=payload(Path(expected['reused_from'])/'work_01/rows.typed.json',expected['members']['work_01/rows.typed.json']);rows=rows['rows'];assert isinstance(samples,list)
 else:
  refs=native(root);made=doc(root/'COMPUTE_COMMIT.json');expected=doc(root/'EXPECTED_READY.json');ext='.json' if root==PIPE/'history2_first_followup_preparation_v1/real_wave_calc_v1' else '.json.gz'
  pairs=[(root/'expected'/(month+ext),expected['members'][month])]+[(root/'compute'/(month+'.'+kind+ext),ref) for kind,ref in made['members'][month].items()]
  loaded={}
  for path,ref in pairs:content,actual=payload(path,ref);pins.append(actual);loaded[path.name]=content
  rows=loaded[month+'.rows'+ext]['rows'];samples=loaded[month+ext]['rows']
 assert len(rows)==record['keys'] and len(samples)==record['samples']==48
 key=lambda r:(r['period_id'],r['source_id'],r['security_id']);actual={key(r):r for r in rows};assert len(actual)==len(rows) and len({key(r) for r in samples})==48
 counts=collections.Counter((r['source_id'],r['value_status']) for r in rows);assert counts==collections.Counter({(r['source'],r['state']):r['n'] for r in record['states']})
 for row in rows:
  assert row['period_id']==month and row['source_id'] in inventory['states'];assert row['actual_published_at'] is row['actual_available_at'] is None
  if row['value_status'] in {'HELD','SOURCE_NULL'}:assert row['raw_value'] is None
 for sample in samples:
  row=actual[key(sample)]
  for field in ['value_status','reason','signal_available_at','latest_input_available_at','actual_available_at','actual_published_at']:assert row[field]==sample[field],(month,key(sample),field)
 records.append(dict(month=month,keys=len(rows),samples=48,finite_sample_cases=sum(x['value_status']=='FINITE' for x in samples),native=refs,payloads=pins,comparison=record['comparison']))
 temp=HERE/'VERIFY_PROGRESS.tmp';temp.write_text(json.dumps(dict(months=len(records),keys=sum(r['keys'] for r in records),last_month=month,effects=False),indent=2));temp.replace(HERE/'VERIFY_PROGRESS.json')
assert len(records)==192 and sum(x['keys'] for x in records)==979354
report=dict(status='ALL192_HISTORY2_MONTHS_NATIVE_RECEIPTS_PAYLOADS_FULL_ROWS_AND9216_PRESPECIFIED_STATE_CLOCK_CASES_VERIFIED',months=192,keys=979354,samples=9216,finite_arithmetic_samples_from_original_checkers=sum(x['finite_sample_cases'] for x in records),states=inventory['states'],records=records,inventory=pin(HERE/'INVENTORY.json'),full_reference_pool_confirmed=False,all_keys_independent_arithmetic=False,numerical_recomputation=False,formal_ledger_updated=False,efficacy_authorized=False,effects=False)
(HERE/'FULL_ROOT_ACCEPTANCE.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in report.items() if k!='records'},ensure_ascii=False))
