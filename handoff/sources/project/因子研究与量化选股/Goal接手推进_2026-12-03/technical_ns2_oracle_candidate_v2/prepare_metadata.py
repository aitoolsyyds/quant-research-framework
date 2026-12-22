"""Freeze original samples+ROOT lasteligible4-component supplement before quotes."""
from pathlib import Path
import json,hashlib,io
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent;I=G/'technical_remaining_buckets_scope_v1';R=G/'technical_bucket27_30_binding_review_v1'
SOURCES=['TALIB::EMA','TALIB::RSI','TALIB::SMA','TALIB::STC']
def wire(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def pin(p):
 p=Path(p).resolve();b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):assert Path(ref['path']).suffix!='.parquet'and pin(ref['path'])==ref;return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_text())
def save(p,d):
 with p.open('xb')as f:f.write(wire(d)+b'\n')
 return pin(p)
def main():
 assert not(H/'PLAN.json').exists();catalog=doc(G/'technical_generic_scope_execution_v2/CATALOG.json');assert len(catalog['pairs'])==316
 profile=pin(G/'technical_ns2_adapter_candidate_v1/ROOT_PROFILE_ADOPTION.json');inputqa=pin(G/'technical_ns2_source_audit_v1/ROOT_SOURCE_ACCEPTANCE.json');rootqa=doc(inputqa['path']);richref=pin(G/'other6_special_overlay_input_v1/INPUT_READY.json');rich=doc(richref['path']);merged=doc(G/'other6_special_overlay_input_v1/CACHE64_SPECIAL_MERGED.json')
 descriptor=pin(G.parent/'研究推进_2026-12-01/阶段5顺序数据验收/G2_既有行情注册适配_v1/source_descriptor.json')
 allrecords=[];sum_original=sum_supplement=0
 for bucket,native in[(27,641563),(30,641950)]:
  carrier=doc(I/f'CARRIER_{bucket}.json');complete=doc(checked(carrier['input_complete']));basecommits=[pin(Path(r['path']).with_suffix('.commit.json'))for r in carrier['parts']]
  for year in['2024','2025']:
   scopepath=I/f'bucket_{bucket}/{year}/SCOPE.json';scope=doc(scopepath);original=doc(R/f'PRESPECIFIED_NS2_{bucket}_{year}.json');pre_ref=pin(R/f'PRESPECIFIED_NS2_{bucket}_{year}.json');qi=doc(checked(scope['qualification_index']));days=[r['observation_session']for r in qi['appointments']]
   with np.load(io.BytesIO(checked(scope['qualification_array']).read_bytes()),allow_pickle=False)as z:
    assert z['date'].tolist()==[a['decision_session']for a in qi['appointments']]
    full={str(int(n)):[days[i]for i in np.flatnonzero(z['state'][:,j]==1)]for j,n in enumerate(z['native'])if int(n)%64==bucket and(z['state'][:,j]==1).any()}
   assert sum(map(len,full.values()))*316==scope['keys'];ns2={str(native):full[str(native)]};ns1={k:v for k,v in full.items()if k!=str(native)}
   fullset={(int(n),d)for n,ds in full.items()for d in ds};a={(int(n),d)for n,ds in ns1.items()for d in ds};b={(int(n),d)for n,ds in ns2.items()for d in ds};assert not(a&b)and a|b==fullset
   last=full[str(native)][-1];orig1=[c for c in original['samples']if c['native']!=native];orig2=[c for c in original['samples']if c['native']==native]
   assert len(orig1)+len(orig2)==len(original['samples'])and all(c['source_ids']==SOURCES for c in original['samples'])
   supplemental_keys=[[last,f'SHARADAR:{native}',s,'outReal']for s in SOURCES];oldkeys={(c['day'],f'SHARADAR:{c["native"]}',s,'outReal')for c in orig2 for s in c['source_ids']};newkeys=[k for k in supplemental_keys if tuple(k)not in oldkeys]
   combined=[dict(c)for c in orig2]
   if newkeys:
    assert len(newkeys)==4;combined.append(dict(native=native,day=last,reasons=['ROOT_LAST_FROZEN_QUALIFIED_TARGET_BEFORE_QUOTES'],source_ids=SOURCES,indexed_first_day=rootqa['first_common_candidates'][str(native)]['first_common_observed']))
   cases1=4*len(orig1);cases2=4*len(combined);sum_original+=original['sample_cases'];sum_supplement+=len(newkeys)
   row=dict(bucket=bucket,year=year,full_scope=pin(scopepath),full_target_sha256=hashlib.sha256(wire(full)).hexdigest(),original_samples=pre_ref,original_cases=original['sample_cases'],original_ns1_cases=cases1,original_ns2_cases=4*len(orig2),supplement_rule='LAST_FROZEN_ELIGIBLE_DATE_FOR_THIS_NATIVE_YEAR_FOUR_EXISTING_ORACLE_COMPONENTS',last_qualified_date=last,supplemental_keys=newkeys,supplemental_key_sha256=hashlib.sha256(wire(newkeys)).hexdigest(),supplemental_cases=len(newkeys),component_structural_axis=316,numeric_supported_components=4,unclaimed_numeric_components=312,quote_reads_for_selection=0,paths={})
   for mode,targets,coords in[('ns1',ns1,orig1),('ns2',ns2,combined)]:
    own=H/'scopes'/f'bucket_{bucket}'/year/mode;own.mkdir(parents=True);targetref=save(own/'TARGETS.json',dict(year=year,bucket=bucket,targets=targets,target_sha256=hashlib.sha256(wire(targets)).hexdigest(),component_keys=316*sum(map(len,targets.values())),appointments=qi['appointments'],qualification_array=scope['qualification_array'],qualification_index=scope['qualification_index'],effects=False))
    pre=dict(status='PRESPECIFIED_SPLIT_AND_ROOT_FOUR_COMPONENT_SUPPLEMENT_BEFORE_EXPECTED',year=year,bucket=bucket,samples=coords,sample_coordinates=len(coords),sample_cases=4*len(coords),target_sha256=hashlib.sha256(wire(targets)).hexdigest(),targets=targetref,component_keys=316*sum(map(len,targets.values())),catalog_components=catalog['pairs'],original_sample_pin=pre_ref,original_samples_preserved=True,root_supplement_cases=len(newkeys)if mode=='ns2'else 0,numeric_expected_frozen=False,quote_reads=0)
    pre_ref_own=save(own/'PRESPECIFIED_READY.json',pre)
    cache=next(r for r in merged['records']if r['bucket']==bucket)
    if mode=='ns1':parts=carrier['parts'];index=carrier['native_index'];census=carrier['census'];controls=complete['controls']+basecommits+[carrier['input_complete']]
    else:parts=[next(p['facts']for p in rich['parts']if p['native']==native)];index=cache['native_index'];census=cache['census'];controls=[profile,inputqa,richref,index,descriptor]
    # Exact original p.calendar contract: the calendar ref must be a member,
    # even when an equal-byte calendar exists at another frozen control path.
    exact_controls={}
    for control in controls+[scope['calendar'],scope['qualification_index'],scope['qualification_array'],index,census]:
     assert control['path']not in exact_controls or exact_controls[control['path']]==control,'CONTROL_PATH_PIN_CONFLICT'
     exact_controls[control['path']]=control
    controls=list(exact_controls.values())
    meta=dict(status='INDEPENDENT_EXPECTED_SCOPE_ONLY_NO_PRODUCTION_ADOPTION',mode=mode,year=year,bucket=bucket,component_keys=pre['component_keys'],targets=targetref,prespecified=pre_ref_own,qual_npz=scope['qualification_array'],qual_index=scope['qualification_index'],calendar=scope['calendar'],native_index=index,census=census,parts=parts,input_controls=controls,prepared_bytes=sum(r['bytes']for r in parts),ns2_profile_adoption=profile,ns2_source_acceptance=inputqa,ns2_rich_ready=richref,ns2_source_descriptor=descriptor,full_scope=pin(scopepath),full_target_sha256=row['full_target_sha256'],original_samples=pre_ref,formal_increment=0)
    sr=save(own/'SCOPE_READY.json',meta);row['paths'][mode]=dict(own=str(own.resolve()),scope=sr,samples=pre_ref_own,targets=targetref,cases=4*len(coords),component_keys=pre['component_keys'])
   assert sum(x['component_keys']for x in row['paths'].values())==scope['keys'];allrecords.append(row)
 save(H/'SAMPLE_SCOPE_DECISION.json',dict(status='ROOT_REVISED_RULE_FROZEN_BEFORE_ANY_REAL_EXPECTED_OR_PRODUCTION',initial_proposal='Lasteligibledate x316components was discussed but no316samplefiles werecreated oradopted.',current_rule='Lasteligibledate x existingindependent SMA/EMA/RSI/STC4components only; originalsamplesretained.312othercomponents structuralchecksremain butnotnumericdenominator.',basis='Originaloracle derive supports4componentroutes only; reuseexistingcapabilities, do not rebuild312formulas fornamespaceadapter.',original_cases=sum_original,supplement_cases=sum_supplement,combined_cases=sum_original+sum_supplement,selection_uses_only_qualification_metadata=True,source_quote_reads=0))
 save(H/'PLAN.json',dict(status='FOUR_SCOPE_NS1_NS2_DISJOINT_SPLIT_AND_NUMERIC_SAMPLES_FROZEN_NOT_EXECUTED',records=allrecords,scope_count=4,expected_subscopes=8,original_cases=sum_original,supplemental_cases=sum_supplement,numeric_expected_cases=sum_original+sum_supplement,structural_components=316,numeric_supported_components=4,unclaimed_numeric_components=312,source_quote_reads=0,actual_oracle_calls=0,factor_calls=0,formal_credit=0))
 print(json.dumps(dict(scopes=4,subscopes=8,original=sum_original,supplement=sum_supplement,numeric_cases=sum_original+sum_supplement,quote_reads=0)))
if __name__=='__main__':main()
