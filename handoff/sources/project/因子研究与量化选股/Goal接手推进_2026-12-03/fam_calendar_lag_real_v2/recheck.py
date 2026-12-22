"""Freeze v2 independent expected from existing INPUTS, then check existing output.

Never imports/calls production gate; never opens original market payloads.
"""
from pathlib import Path
import json,gzip,argparse,hashlib
from collections import Counter
import oracle
HERE=Path(__file__).resolve().parent

def pin(path):
 path=Path(path).resolve();h=hashlib.sha256()
 with path.open('rb')as f:
  for block in iter(lambda:f.read(1048576),b''):h.update(block)
 return dict(path=str(path),bytes=path.stat().st_size,sha256=h.hexdigest())
def checked(ref):assert pin(ref['path'])==ref,ref['path'];return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_text())
def rows(ref):
 with gzip.open(checked(ref),'rt')as f:
  for line in f:yield json.loads(line)
def save(p,d):
 with p.open('x')as f:json.dump(d,f,ensure_ascii=False,allow_nan=False,indent=2);f.write('\n')
 return pin(p)
def main():
 parser=argparse.ArgumentParser();parser.add_argument('phase',choices=['expected','check']);parser.add_argument('--old-run',required=True);parser.add_argument('--run-id',required=True);a=parser.parse_args()
 assert a.run_id.replace('_','').replace('-','').isalnum()
 for ref in doc(HERE/'RELEASE.json')['pins'].values():checked(ref)
 old=Path(a.old_run).resolve();prep=doc(old/'PREPARED.json');made=doc(old/'COMPUTED.json')
 assert pin(old/'PREPARED.json')==made['prepared'] and prep['expected']==made['expected']
 checked(prep['inputs']);checked(prep['expected'])
 folder=HERE/'runs'/a.run_id
 if a.phase=='expected':
  folder.mkdir(parents=True,exist_ok=False)
  cases=[oracle.expected(b)for b in rows(prep['inputs'])]
  expected=save(folder/'EXPECTED.json',dict(cases=cases,inputs=prep['inputs'],old_expected=prep['expected'],old_prepared=pin(old/'PREPARED.json'),old_computed=pin(old/'COMPUTED.json'),oracle=pin(HERE/'oracle.py'),gate_imported=False,gate_outputs_opened_for_expected=False,market_payload_opens=0,formal_credit=0))
  save(folder/'EXPECTED_READY.json',dict(expected=expected,output=made['output'],old_run=str(old),formal_credit=0))
 else:
  ready=doc(folder/'EXPECTED_READY.json');assert ready['old_run']==str(old) and ready['output']==made['output']
  expected=doc(checked(ready['expected']));assert expected['inputs']==prep['inputs'] and expected['oracle']==pin(HERE/'oracle.py')
  wants=expected['cases'];count=0;states=Counter()
  for r in rows(made['output']):
   w=wants[count];count+=1
   assert (r['native'],r['month'],r['state_candidate'])==(w['native'],w['month'],w['state_candidate'])
   assert [e['status']for e in r['all_five_lag_diagnostics']]==w['lag_statuses']
   assert not r['final_factor_certified'] and r['formal_credit']==r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==0
   states[r['state_candidate']]+=1
  assert count==len(wants)==made['keys']
  save(folder/'CHECK.json',dict(status='EXISTING_GATE_CANDIDATES_MATCH_PREFROZEN_TYPED_CLOCK_V2_EXPECTED',keys=count,counts=dict(states),expected=ready['expected'],output=made['output'],market_payload_opens=0,gate_recomputed=False,final_factor_certified=False,formal_credit=0))
if __name__=='__main__':main()
