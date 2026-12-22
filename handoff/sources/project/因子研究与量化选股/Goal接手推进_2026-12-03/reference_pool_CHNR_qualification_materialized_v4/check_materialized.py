"""Independent full-array, census, clock, binding and target-set readback."""
import hashlib,copy
from collections import Counter,defaultdict
from datetime import datetime
from common import *

def compare(old,new,patches,col):
 assert set(old)==set(new);changes={}
 for key in old:
  assert old[key].shape==new[key].shape and old[key].dtype==new[key].dtype
  if key not in ['state','reason']:assert np.array_equal(old[key],new[key]),('OTHER_LANE_CHANGED',key);continue
  assert np.array_equal(old[key][:,:col],new[key][:,:col])and np.array_equal(old[key][:,col+1:],new[key][:,col+1:]),('OTHER_NATIVE_CHANGED',key)
  expected=old[key][:,col].copy();seen=set()
  for p in patches:
   i=p['source_index'];assert i not in seen and p['source_native_column']==col;seen.add(i)
   before=p['old_state_code'if key=='state'else'old_reason_code'];after=p['new_state_code'if key=='state'else'new_reason_code'];assert int(expected[i])==before;expected[i]=after
  assert np.array_equal(expected,new[key][:,col]),('CHNR_ROW_OR_INTEGER_CODE_MISMATCH',key)
  changes[key]=int(np.count_nonzero(old[key]!=new[key]));assert changes[key]==len(patches)
 return changes

def check_clock(node):
 assert node['domain']=='XNAS_COMMON_NATIVE_V2_1'and node['is_XNAS_roster']is True and node['actual_published_at']is node['actual_available_at']is None
 assert node['known_at_model']is not None and datetime.fromisoformat(node['known_at_model'])<=datetime.fromisoformat(node['asof_at'])

def check_binding(binding,ctx):
 p=binding['payload'];wanted={'qualification_version','original_domain','original_source_pins','original_rules','original_D65_qualification','original_monthly_ready','original_daily_scopes','accepted_type_evidence','type_adapter','type_adapter_code_release','independent_v3_ready','independent_integer_patches','root_materialization_adoption','materializer_code_release','conditional_snapshot_policy_retained','strict_historical_PIT','retained_array_completion'};assert set(p)==wanted
 assert p['qualification_version']==VERSION and p['original_domain']=='XNAS_COMMON_NATIVE_V2_1'
 assert p['accepted_type_evidence']==ctx['root']['source_fact_adoption']and p['type_adapter']==pin(A.H/'adapter.py')and p['type_adapter_code_release']==pin(A.H/'CODE_RELEASE.json')
 assert p['original_source_pins']==ctx['ready']['source']and p['original_D65_qualification']==pin(A.D65/'qualification.py')and p['original_monthly_ready']==pin(A.Q/'READY.json')
 hand=doc(A.HANDOFF)['d65_future_prepared_inputs'];assert p['original_rules']=={k:hand[k]for k in ['engine','predicate','canonical_v2_1','calendar','compressed_prepared_intervals']}
 assert p['original_daily_scopes']==[pin(G/'technical_full_history_scope_v1'/f'{y}.json')for y in range(2010,2026)]
 assert p['independent_v3_ready']==ctx['root']['v3_ready']and p['independent_integer_patches']==ctx['root']['integer_patches']and p['root_materialization_adoption']==ctx['manifest']['root_adoption']and p['materializer_code_release']==pin(H/'CODE_RELEASE.json')
 assert p['conditional_snapshot_policy_retained']is True and p['strict_historical_PIT']is False
 assert p['retained_array_completion']==ctx['manifest']['retained_arrays'];retained=doc(checked(p['retained_array_completion']));assert doc(checked(retained['old_produce_exit']))['native_exit']==1
 wire=json.dumps(p,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode();assert binding['source_fingerprint']==hashlib.sha256(wire).hexdigest();assert binding['source_fingerprint']not in {v['sha256']for v in p['original_rules'].values()}

def count_row(row):return {name:int(np.count_nonzero(row==code))for name,code in [('EXCLUDED',0),('ELIGIBLE',1),('UNKNOWN',2)]}

def run():
 ctx=inputs();mr=doc(H/'MATERIALIZED_READY.json');binding=doc(checked(mr['binding']));check_binding(binding,ctx);br=mr['binding'];fp=binding['source_fingerprint'];monthly=doc(checked(mr['monthly']));daily=doc(checked(mr['daily']));union=doc(checked(mr['target_union']));oldready=doc(A.Q/'READY.json')
 retained=doc(checked(ctx['manifest']['retained_arrays']))
 for relative,ref in retained['files'].items():
  actual=pin(H/relative);assert actual['bytes']==ref['bytes']and actual['sha256']==ref['sha256'],'RECOMPRESSED_OR_DIFFERENT_RETAINED_ARRAY'
 assert monthly['qualification_version']==daily['qualification_version']==union['qualification_version']==VERSION and monthly['source_binding']==daily['source_binding']==union['source_binding']==br
 assert monthly['source_fingerprint']==daily['source_fingerprint']==fp;assert set(monthly['nodes'])==set(oldready['nodes'])and monthly['parts']==oldready['parts']and set(daily['years'])==set(str(y)for y in range(2010,2026))
 assert pin(A.Q/'axis.npz')['sha256']==monthly['axis']['sha256'];checked(monthly['axis'])
 with np.load(monthly['axis']['path'],allow_pickle=False)as a:natives=a['native'].copy()
 membership={b:defaultdict(list)for b in range(64)};allmonthly=Counter();alldaily=Counter();proofs=[];rows_seen=set();component_total=0
 original_years={doc(G/'technical_full_history_scope_v1'/f'{y}.json')['qualification_array']['path']:(str(y),doc(G/'technical_full_history_scope_v1'/f'{y}.json'))for y in range(2010,2026)}
 for path,s in sorted(ctx['sources'].items()):
  patches=ctx['groups'][path];col=s['col'];assert int(natives[col])==119247
  with np.load(checked(s['ref']),allow_pickle=False)as a:old={k:a[k].copy()for k in a.files}
  if s['kind']=='nodes':
   part=Path(path).parent.name;newcommit=doc(H/'monthly'/part/'COMMIT.json');assert newcommit['original_raster']==s['ref']and newcommit['original_commit']==pin(Path(path).parent/'COMMIT.json')and newcommit['keys']==doc(Path(path).parent/'COMMIT.json')['keys'];assert newcommit['reason_codes']==doc(Path(path).parent/'COMMIT.json')['reason_codes'];assert newcommit['qualification_version']==VERSION and newcommit['source_binding']==br and newcommit['source_fingerprint']==fp;ref=newcommit['raster']
  else:
   year,scope=original_years[path];record=daily['years'][year];assert record['original_scope']==pin(G/'technical_full_history_scope_v1'/f'{year}.json')and record['qualification_version']==VERSION and record['source_binding']==br and record['source_fingerprint']==fp;ref=record['raster'];index=doc(checked(record['index']));oldindex=doc(checked(scope['qualification_index']))
   added={'original_index','original_approval','original_origin','qualification_version','source_binding','source_fingerprint'};assert set(index)==set(oldindex)|added
   assert index['original_index']==scope['qualification_index']and index['original_approval']==oldindex['approval']and index['original_origin']==oldindex['origin'];assert index['approval']==dict(root_materialization_adoption=ctx['manifest']['root_adoption'],meaning='ISOLATED_MATERIALIZATION_ONLY_NOT_DEPLOYMENT')and index['origin']=='REAL_ORIGINAL_ARRAYS_PLUS_ROOT_VERIFIED_TYPE_DELTA_CANDIDATE'
   assert index['qualification_version']==VERSION and index['source_binding']==br and index['source_fingerprint']==fp
   for key in set(oldindex)-{'dates','origin','approval'}:assert index[key]==oldindex[key],('OLD_INDEX_CLOCK_OR_SOURCE_FIELD_CHANGED',year,key)
  with np.load(checked(ref),allow_pickle=False)as a:new={k:a[k].copy()for k in a.files}
  change=compare(old,new,patches,col)
  for p in patches:
   e=ctx['expected'][(p['role'],p['key'])];assert p['new_reason_code']==e['enum'][p['new_reason']]and p['old_reason_code']==e['enum'][p['old_reason']];rows_seen.add((p['role'],p['key']))
  if s['kind']=='nodes':
   for key,original in oldready['nodes'].items():
    if original['part']!=part:continue
    item=monthly['nodes'][key];assert item['node']==original['node']and item['part']==original['part']and item['index']==original['index'];check_clock(item['node']);i=item['index'];assert str(new['keys'][i])==key
    assert item['original_census']==count_row(old['state'][i])==original['census']and item['census']==count_row(new['state'][i]);assert item['census']['ELIGIBLE']==original['census']['ELIGIBLE']+1 and item['census']['UNKNOWN']==original['census']['UNKNOWN']-1 and item['census']['EXCLUDED']==original['census']['EXCLUDED'];assert item['qualification_version']==VERSION and item['source_binding']==br and item['source_fingerprint']==fp;allmonthly.update(item['census'])
    if key.startswith('DELAYED:'):
     raw=key.split(':')[1];month=raw[:4]+'-'+raw[4:]
     for n in natives[new['state'][i]==1]:membership[int(n)%64][str(int(n))].append(month)
  else:
   assert len(index['dates'])==len(index['appointments'])==record['observations']
   for i,(item,previous)in enumerate(zip(index['dates'],oldindex['dates'],strict=True)):
    assert set(item)==set(previous)and{k:v for k,v in item.items()if k!='counts'}=={k:v for k,v in previous.items()if k!='counts'};assert item['counts']==count_row(new['state'][i])and previous['counts']==count_row(old['state'][i]);alldaily.update(item['counts']);check_clock(index['appointments'][i]['qualification_node']);assert str(new['date'][i])==index['appointments'][i]['decision_session']
   target=doc(H/'targets'/f'daily_bucket15_{year}.json');assert target['qualification_array']==ref and target['qualification_index']==record['index']and target['source_binding']==br and target['qualification_version']==VERSION;oldjobs=[j for j in scope['jobs']if j['native']%64==15];assert[j for j in target['jobs']if j['native']!=119247]==oldjobs
   assert all(j['native']%64==15 for j in target['jobs'])and len({j['native']for j in target['jobs']})==len(target['jobs'])==len(oldjobs)+1
   by_native={int(n):i for i,n in enumerate(new['native'])}
   for job in target['jobs']:
    obs=[a['observation_session']for i,a in enumerate(index['appointments'])if int(new['state'][i,by_native[job['native']]])==1];assert job['observations']==len(obs)and job['component_keys']==316*len(obs);assert job['observation_dates_sha256']==hashlib.sha256(json.dumps(obs,separators=(',',':')).encode()).hexdigest()
  proofs.append(dict(original=s['ref'],candidate=ref,changed_cells=change,other21051_columns_exact=True,non_state_reason_lanes_exact=True));del old,new
 assert rows_seen==set(ctx['expected']);assert allmonthly==mr['monthly_cell_census']and alldaily==mr['daily_cell_census']
 assert len(union['monthly_bucket_targets'])==64;total=0
 for row in union['monthly_bucket_targets']:
  b=row['bucket'];candidate={n:sorted(m)for n,m in membership[b].items()};scope=doc(checked(row['scope']));original=doc(G/'momvol_own_filter_v2'/f'SCOPE_{b:02d}.json');oldtargets={n:sorted(m)for n,m in original['targets'].items()}
  assert candidate=={n:sorted(m)for n,m in scope['targets'].items()};assert row['keys']==sum(map(len,candidate.values()));total+=row['keys']
  if b==15:
   assert set(candidate)==set(oldtargets)|{'119247'}and all(candidate[n]==oldtargets[n]for n in oldtargets)and len(candidate['119247'])==192 and row['added_keys']==192 and scope['source_binding']==br and scope['target_keys']==row['keys']
   pairs=sorted((int(n),m)for n,months in candidate.items()for m in months);wire=json.dumps(pairs,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode();assert scope['target_sha256']==hashlib.sha256(wire).hexdigest()
  else:assert row['scope']==pin(G/'momvol_own_filter_v2'/f'SCOPE_{b:02d}.json')and candidate==oldtargets and row['added_keys']==0
 assert total==union['monthly_candidate_keys']==489869 and alldaily['ELIGIBLE']==10267819
 original_full=doc(G/'technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json');oldrows={(r['bucket'],r['year']):r for r in original_full['rows']};assert len(union['daily_bucketyear_targets'])==len(oldrows)==1024
 for row in union['daily_bucketyear_targets']:
  key=row['bucket'],row['year'];base=oldrows[key];assert row['original_bucketyear_record']==base and row['new_dispatch_allowed']is False
  if row['bucket']==15:
   target=doc(checked(row['target_scope']));assert row['native_years']==base['native_years']+1==len(target['jobs'])and row['keys']==sum(j['component_keys']for j in target['jobs'])
  else:assert row['year_scope']==base['year_scope']and row['native_years']==base['native_years']and row['keys']==base['keys']and'target_scope'not in row
  component_total+=row['keys']
 assert component_total==union['technical_candidate_component_keys']==3243359220+4024*316
 save(H/'INDEPENDENT_CHECK.json',dict(status='PASS_FULL_ARRAYS_CENSUS_CLOCK_BINDING_AND_TARGET_UNION',binding=mr['binding'],materialized=pin(H/'MATERIALIZED_READY.json'),source_rasters=len(proofs),proofs=proofs,monthly_nodes=456,daily_nodes=4024,complete_original_rule_recalculations=0,comparison='ALL_ORIGINAL_AND_NEW_ARRAY_CELLS;NOT_ALL_SECURITIES_RULE_REDERIVATION',monthly_target_union=489869,daily_target_union=10267819,target_affected_bucket=15,source_csv_semantic_reaudit=False,factor_arithmetic=0,qualification_deployed=False,formal_credit=0));print('PASS34 full arrays/4480integer deltas/allothercells;newcensus/clock/binding/targetunion')
if __name__=='__main__':run()
