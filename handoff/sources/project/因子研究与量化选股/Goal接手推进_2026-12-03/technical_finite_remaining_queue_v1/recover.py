"""Shared preparation and final bounded union only; numerical calls live in exact group stubs."""
from pathlib import Path
from collections import Counter
from hashlib import sha256
import importlib.util,json,os,sys
import api
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent

def prepare():
 plan=api.doc(HERE/'PLAN.json')
 for ref in plan['source_pins']+api.doc(HERE/'CODE_RELEASE.json')['pins']:api.checked(ref)
 adopted=api.doc(api.checked(plan['adopted_first8']));first=plan['groups'][0]
 assert adopted['scope']['sources']==first['sources']and adopted['accepted_keys']==first['components']==13 and adopted['scope']['date']=='2024-01-02'
 for key in ['group_wire','result','native_exit','native_launch','source_events']:api.checked(adopted[key])
 e=api.doc(adopted['native_exit']['path']);l=api.doc(adopted['native_launch']['path']);r=api.doc(adopted['result']['path']);assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==r['pid']and e['identity']==l['identity']
 prepared=[]
 for item in plan['groups'][1:]:
  scope=HERE/'scopes'/item['id'];ns=api.bound(scope);result=ns['prepare']();assert result['components']==item['components']and result['original_gold_keys']==item['sample_keys'];ref=api.save(scope/'PREPARED.json',result);prepared.append(dict(group=item['id'],prepared=ref));print(item['id']+' metadata prepared',flush=True)
 return dict(status='FINITE_REMAINING24_GROUP_METADATA_AND_SHARED_INPUT_PREPARED_NO_FACTOR',pid=os.getpid(),prepared=prepared,reused_first8=plan['adopted_first8'],new_groups=24,sources=188,components=209,source_groups=25,factor_calls=0)

def aggregate():
 plan=api.doc(HERE/'PLAN.json');adopted=api.doc(api.checked(plan['adopted_first8']));wires=[adopted['group_wire']];records=[]
 for item in plan['groups'][1:]:
  record=api.phase_evidence(HERE/'scopes'/item['id'],item);records.append(record);wires.append(record['wire'])
 # Finite209 rows are bounded by whole raw-byte128MiB, no recursive trajectories/runtime.
 assert sum(r['bytes']for r in wires)<=128<<20;rows=[]
 for ref in wires:
  with api.checked(ref).open('rb')as f:
   for line in f:rows.append(json.loads(line))
 rows.sort(key=lambda r:tuple(r[k]for k in ['period_id','security_id','source_id','component_id']));expected={(plan['day'],'SHARADAR:109467',s,c)for group in plan['groups']for s,c in group['component_pairs']};assert len(rows)==len(expected)==209
 sys.path.insert(0,str(GOAL.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(GOAL.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
 codecpath=GOAL.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265列式有界对照入口_v140/codec.py';c=api.original().module(codecpath,'_finite_union_original_codec');window=c.Window(c.table_from_pin(plan['window'],'window',16<<20));keys={tuple(row[k]for k in c.KEY)for row in rows};assert keys==expected
 states=dict(Counter(row['status']for row in rows));tables,canonical=c.encode(rows,window);packed=WireBook(c).pack(tables);folder=HERE/'aggregate';folder.mkdir();refs={name:c.write_parquet(folder/(name+'.parquet'),t)for name,t in packed.items()};del packed,tables,rows
 sys.path.insert(0,str(GOAL/'technical_daily_compact_assembly_candidate_v4'));from bounded_reader import Reader
 commit=dict(keys=209,canonical=canonical,states=states,tables=refs,window=plan['window'],scope='FINITE188_COMPONENT209_ONLY_20240102_NOT_FULL265',sources=188,full265_complete=False);reader=Reader(compact);got,hit=reader(c,commit,folder,WireBook(c),window,absorb=True);assert got==expected and hit==states
 cref=api.save(folder/'COMMIT.json',commit)
 return dict(status='ALL_FINITE188_209COMPONENTS_ONE_DAY_UNION_PASSED_NOT_FULL265',pid=os.getpid(),commit=cref,keys=209,sources=188,states=states,reused_first8=plan['adopted_first8'],new_groups=records,original_numeric_samples=1,all_keys_independent_arithmetic=False,raw_checkpoints_retained_for_root_audit_not_102table_layout=True,formal_credit=0)

def main():
 assert len(sys.argv)==3 and sys.argv[1]in['prepare','aggregate'];kind=sys.argv[1];assert sys.argv[2]in['finite.queue.prepare','finite.queue.aggregate'];result=globals()[kind]();api.save(HERE/('PREPARED.json'if kind=='prepare'else'AGGREGATED.json'),result)
if __name__=='__main__':main()
