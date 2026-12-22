from pathlib import Path
import json,hashlib
HERE=Path(__file__).resolve().parent
BASE=HERE.parents[1];PIPE=BASE/'本地自动流水线_2026-12-03';TARGET=PIPE/'adapters/author_rule_v2'
def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def write(p,d):
 with p.open('x') as f:json.dump(d,f,ensure_ascii=False,indent=2)
vpath=HERE/'VERIFIED.json';v=json.loads(vpath.read_bytes());assert v['status']=='FULL188_CANDIDATE_INTEGRITY_AND_OLD_REPLAY_VERIFIED_NOT_ADOPTED' and v['months']==188 and v['sample_keys']==548208
plan=json.loads((HERE/'plan.json').read_bytes());old={row['year']:row['ready'] for row in plan['years']};m={};releases=[]
for year in sorted(old):
 months={k:row['expected'] for k,row in v['periods'].items() if k.startswith(year)}
 p=TARGET/('expected_'+year+'.json');write(p,dict(status='INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2',effects=False,months=months,scope='prespecified_samples_only',impact_verification=pin(vpath),original_ready=old[year],source_rule_version='annual_overlap_keep_latest_datadate_same_modeled_windows',limits=['No all-key independent arithmetic claim','Modeled financial clocks; actual publication unknown preserved']))
 ref=pin(p);assert ref['bytes']<65536
 releases.append(ref)
 for period in months:m[period]=dict(original_ready=old[year],ready=ref)
assert len(m)==188
manifest=TARGET/'expectation_map.json';write(manifest,dict(status='VERIFIED_ANNUAL_OVERLAP_EXPECTATION_MAP_V2',effects=False,months=m,impact_verification=pin(vpath),old_index=plan['index'],old_index_acceptance=plan['index_acceptance'],source_rule=dict(path=str(BASE/'数据备份/OSAP_2026.10/公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode/DataDownloads/CompustatAnnual.py'),sha256='231343c3f9d54c88d4fbc303b28556571e07e09f778134519f5d45595b68701d'),excluded_existing4=plan['excluded_existing4']))
oldpolicy=PIPE/'adapters/production_runtime_v1/queue_adoption_fiscal_201210_202512_v1.json';raw=oldpolicy.read_bytes();assert hashlib.sha256(raw).hexdigest()=='9b31d68b1524be1b48cdcb45c33cbeb298f0a2ccb358a2253f0274f06ed6db5b';policy=json.loads(raw);policy['adapter_controls']['author_rule_v2_expectations']=pin(manifest);write(TARGET/'queue_adoption.json',policy)
write(TARGET/'READY.json',dict(status='VERSIONED_EXPECTATION_BINDING_READY_NO_PRODUCTION_STARTED',expectation_map=pin(manifest),year_readiness=releases,policy=pin(TARGET/'queue_adoption.json'),wrapper=pin(TARGET/'versioned.py'),prior_policy=pin(oldpolicy),effects=False))
print('frozen188 month mapping; old expectations unchanged')
