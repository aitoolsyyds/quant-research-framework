"""Saved316 row fragment storage/ordered cold restore, no factor calculation."""
from pathlib import Path
from collections import Counter
from hashlib import sha256
import gzip,importlib.util,json,os,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03';NUM=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with p.open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def main():
 assert sys.argv[1:]==['storage','source.groups'];plan=doc(HERE/'PLAN.json')
 for ref in plan['source_pins']+doc(HERE/'CODE_RELEASE.json')['pins']:assert pin(ref['path'])==ref
 sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
 sys.path.insert(0,str(GOAL/'technical_daily_compact_assembly_candidate_v4'));from bounded_reader import Reader
 p=NUM/'C_技术265列式有界对照入口_v140/codec.py';sp=importlib.util.spec_from_file_location('_group_original_codec',p);c=importlib.util.module_from_spec(sp);sp.loader.exec_module(c);c.pa.set_cpu_count(2);c.pa.set_io_thread_count(2)
 rows=[]
 with gzip.open(plan['source']['path'],'rb')as f:
  for line in f:rows.append(json.loads(line))
 del line
 expected={tuple(r[k]for k in c.KEY):(c.fiscal.line(r),c.raw_payload(r))for r in rows};assert len(expected)==316
 window=c.Window(c.table_from_pin(plan['window'],'window',16<<20));book=WireBook(c);root=HERE/'fragments';root.mkdir();entries=[];allkeys=set();encoded_total=0
 for group in plan['groups']:
  selected=[r for r in rows if r['source_id']in group['sources']];selected.sort(key=lambda r:tuple(r[k]for k in c.KEY));keys={tuple(r[k]for k in c.KEY)for r in selected};assert len(keys)==group['component_keys']and not keys.intersection(allkeys);allkeys.update(keys)
  tables,canonical=c.encode(selected,window);packed=book.pack(tables);folder=root/group['id'];folder.mkdir();refs={name:c.write_parquet(folder/(name+'.parquet'),table)for name,table in packed.items()};encoded_total+=sum(r['bytes']for r in refs.values());states=dict(Counter(r['status']for r in selected));commit=dict(keys=len(keys),canonical=canonical,states=states,tables=refs,window=plan['window'],source_group=group,partial_scope_not_full_day=True)
  cref=save(folder/'COMMIT.json',commit);entries.append(dict(group=group,commit=cref));del selected,tables,packed
 assert allkeys==set(expected)and encoded_total<=128<<20
 # Original content assets may refer backward: restore the exact manifest chain, never skip predecessors.
 cold=WireBook(c);reader=Reader(compact);restored={};states=Counter()
 for item in entries:
  ref=item['commit'];cm=doc(ref['path']);folder=Path(ref['path']).parent
  def visit(row):
   key=tuple(row[k]for k in c.KEY);assert key not in restored and(c.fiscal.line(row),c.raw_payload(row))==expected[key];restored[key]=(c.fiscal.line(row),c.raw_payload(row));states[row['status']]+=1
  got,_=reader(c,cm,folder,cold,window,absorb=True,visit=visit);assert len(got)==item['group']['component_keys']
 assert restored==expected
 canonical=sha256(b''.join(restored[k][0]for k in sorted(restored))).hexdigest();assert canonical==plan['canonical']
 # Count shared window once; fragmentation must not turn whole128MiB into per-batch allowance.
 union_logical=window.arrow_bytes+sum(e['full_expanded_arrow_bytes']-window.arrow_bytes for e in reader.events);union_declared=window.arrow_bytes+sum(e['declared_compact_plus_window']-window.arrow_bytes for e in reader.events);assert union_logical<=128<<20 and union_declared<=128<<20
 gold={tuple(k):next(x['group']['id']for x in entries if k[2]in x['group']['sources'])for k in plan['original_gold_keys']}
 result=dict(status='SAVED316_SOURCE_GROUP_STORAGE_CHAIN_UNION_FULL_WIRE_RAWBITS_EQUAL',pid=os.getpid(),groups=len(entries),finite_groups=sum(x['kind']=='finite'for x in plan['groups']),recursive_groups=sum(x['kind']=='recursive'for x in plan['groups']),keys=316,canonical=canonical,states=dict(states),manifest=entries,original_gold_group_map=[dict(key=list(k),group=v)for k,v in gold.items()],whole128MiB=dict(encoded_bytes=encoded_total,logical_bytes=union_logical,declared_bytes=union_declared,window_counted_once=True),factor_calls=0,mathematical_subset_equivalence_not_executed=True)
 save(HERE/'RESULT.json',result);print(json.dumps({k:result[k]for k in ['status','pid','groups','finite_groups','recursive_groups','keys','canonical','whole128MiB','factor_calls']},ensure_ascii=False))
if __name__=='__main__':main()
