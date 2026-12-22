from collections import Counter
from shared import *
from metadata import check_canonical,expected_canonical
def prepare_proof(b,r):
 root=H/'runs'/f'bucket_{b:02d}';d=doc(root/'PREPARED_BUCKET.json');need(d['source_plan']==r and d['keys']==r['keys']and d['new_keys']==r['new_keys']and len(d['batches'])==len(r['batch_counts']),'PREPARED_SCOPE')
 for ref,n in zip(d['batches'],r['batch_counts'],strict=True):
  p=doc(checked(ref));need(p['keys']==n and p['release']==pin(H/'RELEASE.json'),'PREPARED_BATCH_KEYS_RELEASE');checked(p['inputs'])
 for ref in d['native_row_pins']:checked(ref)
 return pin(root/'PREPARED_BUCKET.json')
def batch_proof(b,i,n):
 f=H/'runs'/f'bucket_{b:02d}/batch_{i:02d}';c=doc(f/'CHECK.json');p=doc(f/'PREPARED.json');w=doc(f/'EXPECTED_READY.json');r=doc(f/'PRODUCED.json');need(c['status']=='FULL_BATCH_OWN_BOUND_EXPECTED_STATES_MATCH'and c['keys']==p['keys']==n<=1000 and c['formal_credit']==c['finite_arithmetic_cases']==0 and not c['final_factor_certified'],'REAL_BATCH_CHECK')
 need(w['prepared']==pin(f/'PREPARED.json')and r['expected_ready']==pin(f/'EXPECTED_READY.json')and c['expected']==w['expected']and c['output']==r['output']and c['inputs']==p['inputs'],'BATCH_SOURCE_CHAIN');counts=Counter();seen=set()
 for a,expect,bu in zip(rows(r['output']),doc(checked(w['expected']))['cases'],rows(p['inputs']),strict=True):
  k=a['native'],a['month'];need(k==(expect['native'],expect['month'])==(bu['fact']['native'],bu['fact']['month'])and k not in seen and k[0]%64==b,'DISJOINT_BATCH_KEYS');seen.add(k);need(a['state_candidate']==expect['state_candidate']and a['input_admission']==expect['admitted_prefix']==bu['admitted'],'FROZEN_INDEPENDENT_INTEGER_EXPECTATION');check_canonical(a,bu,expect,doc(checked(bu['scope'])));counts[a['state_candidate']]+=1
 need(len(seen)==n and dict(counts)==c['counts'],'FULL_BATCH_COUNTS');return dict(keys=n,counts=dict(counts),artifacts=[pin(f/name)for name in ['PREPARED.json','EXPECTED_READY.json','PRODUCED.json','CHECK.json']]+[p['inputs'],w['expected'],r['output']])
def reuse12():
 root=doc(FIRST/'ROOT_ACCEPTANCE.json');need(root['status']=='ROOT12_REAL_OWN_BOUND_CANDIDATES_AND_NATIVE_PHASES_VERIFIED_NOT_FINAL_FACTOR'and root['keys']==12,'ROOT12_REUSE')
 for p in ['prepare','expected','produce','check']:
  actual=native(FIRST,'momvol.own.bound.bucket00.prespecified12',p);need({k:actual[k]for k in ['exit','launch']}==root['native'][p],'EXACT_ROOT12_NATIVE')
 c=doc(FIRST/'CHECK.json');w=doc(FIRST/'EXPECTED_READY.json');r=doc(FIRST/'PRODUCED.json');wanted=doc(checked(w['expected']))['cases'];prepared=doc(FIRST/'PREPARED.json');keys=[];counts=Counter();mapping=[]
 for a,e,bu in zip(rows(r['output']),wanted,rows(prepared['inputs']),strict=True):
  need((a['native'],a['month'],a['state_candidate'])==(e['native'],e['month'],e['state_candidate']),'EXACT_ROOT12_STATE');keys.append([a['native'],a['month']]);counts[a['state_candidate']]+=1
  expected=expected_canonical(bu,e,doc(checked(bu['scope'])));converted=canonical(bu['fact'],dict(a,latest_required_at=a['latest_input_available_at']),bu);need(converted==expected,'ROOT12_VERSION_MAPPING_INDEPENDENT_EXPECTED')
  for field,value in a.items():
   if field not in['project_version','context_version']:need(converted.get(field)==value,'ROOT12_ONLY_VERSION_RELABELED:'+field)
  mapping.append(dict(native=a['native'],month=a['month'],old_project_version=a['project_version'],old_context_version=a['context_version'],new_project_version=PV,new_context_version=CV,state_unchanged=True,new_gate_calls=0))
 need(len(keys)==12 and dict(counts)==root['counts']==c['counts'],'EXACT12_COUNTS')
 need(set(map(tuple,keys))=={(x['native'],x['month'])for x in doc(V/'PRESPECIFIED_00.json')['coordinates']},'PRESPECIFIED_REUSE_KEYS')
 return dict(root=pin(FIRST/'ROOT_ACCEPTANCE.json'),check=pin(FIRST/'CHECK.json'),expected=w['expected'],candidate=r['output'],keys=keys,counts=dict(counts),canonical_mapping=mapping,formal_credit=0)
