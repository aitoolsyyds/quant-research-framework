from pathlib import Path
import json,collections,re,copy,hashlib,subprocess,resource
H=Path(__file__).resolve().parent;ROOT=Path.cwd();C=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_V24独立真实数学复算_v1';R=C/'run1';IO=7805724;cache={};pins=[]
def read(p):
 global IO
 if p not in cache:
  raw=p.read_bytes();IO+=len(raw);assert IO<=40*1024**2;pins.append(dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest()));cache[p]=json.loads(raw)
 return cache[p]
diffs=read(R/'differences.json');assert len(diffs)==9444;groups=collections.defaultdict(list);reasons=[]
for d in diffs:
 path=d['path']
 if path.endswith('.input_cells') or 'difference' in d or 'lengths' in d:raise AssertionError('UNEXPECTED_STRUCTURAL_OR_NUMERIC_DIFFERENCE')
 if path.endswith('.field'):groups[path.rsplit('[',1)[0]].append(d)
 elif path.endswith('.reason'):reasons.append(d)
 else:raise AssertionError('UNCLASSIFIED_DIFFERENCE')
def document(path):
 name=re.split(r'[.\[]',path,1)[0];return read(R/'independent_evidence.json')if name=='target_evidence'else read(R/'cohorts'/(name+'.json'))
def at(obj,path):
 for key,index in re.findall(r'([A-Za-z_][A-Za-z_0-9]*)|\[([0-9]+)\]',path):
  obj=obj[key]if key else obj[int(index)]
 return obj
annual=targets=0;proof=[]
for parent,changes in groups.items():
 suffix=parent.split('.',1)[1]if '.'in parent else ''
 if parent.startswith('target_evidence['):suffix=parent[len('target_evidence'):]
 source=at(document(parent),suffix);assert isinstance(source,list)
 altered=copy.deepcopy(source)
 for d in changes:
  idx=int(re.search(r'input_cells\[([0-9]+)\]\.field$',d['path']).group(1));assert source[idx]['field']==d['independent'];altered[idx]['field']=d['producer']
 canon=lambda rows:collections.Counter(json.dumps(x,sort_keys=True,separators=(',',':'))for x in rows)
 assert canon(source)==canon(altered),parent
 if parent.startswith('RD_'):
  assert len(source)==3 and len({r['field']for r in source})==3;annual+=1
 else:targets+=1
 proof.append(dict(parent=parent,rows=len(source),retained_duplicate_count=len(source)-len(canon(source)),field_changes=len(changes)))
for d in reasons:
 assert d['independent']=='MISSING_CALENDAR_CARRIER'and d['producer']=='SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'
 parent=d['path'].rsplit('.',1)[0];row=at(document(parent),parent.split('.',1)[1]);assert row['state']=='SOURCE_NULL'and row['rank']is None and row['ratio']is None and row['input_cells']==[]
assert (len(groups),annual,targets,len(reasons))==(2618,2313,305,304)
result=read(R/'result.json');assert result['rows']==5180 and result['rank_pools']==5 and result['annual_cohorts']==12 and result['original_source_reads']==0 and result['payload_opens_max']==1
assert result['maximum_numeric_difference']=='3E-78'and result['maximum_120_difference']=='2.97E-76'
public=subprocess.run([str(ROOT/'.venv-qlib/bin/python'),'-B',str(C/'test_public.py')],capture_output=True,text=True,timeout=20);assert public.returncode==0;public_result=json.loads(public.stdout);assert public_result['passed']and len(public_result['checks'])==23
out=dict(status='PASS_ROOT_COMPLETE_TYPED_REFERENCE_MULTISETS_AND_STRICT_ENUM_ALIAS_PLUS_PUBLIC23',reference_parent_lists=len(groups),annual_unique_threefield_lists=annual,target_lists=targets,reason_alias_rows=len(reasons),all_original_differences_classified=len(diffs),remaining_unclassified=0,root_public_checks=public_result['checks'],root_public_exit=0,root_actual_checkpoint_bytes=IO,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,new_D_payload_reads=0,new_original_source_reads=0,no_tolerance_change=True,no_frozen_result_changes=True,scope='Fullaffectedtypedref parent multiset reconstruction using recordedfielddeltasandCownanswers; underlyingCcomparatordidnotshortcircuitfielddifference andcheckedallotherattributes. Rankreason aliasonlyforSOURCE_NULL emptycarrier,noinputrefs. MathematicalCrun/producerkernels separatelyreviewed; rootdidnotrecomputeallfinancialpayloadsagain',inputs=pins,comparison_summary=result)
(H/'result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');(H/'parent_proofs.json').write_text(json.dumps(proof,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in out.items()if k not in ['inputs','root_public_checks','comparison_summary']},ensure_ascii=False))
