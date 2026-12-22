"""Bind small metadata and local outputs only. No GB-source hashes or body reads."""
from pathlib import Path
from datetime import datetime,timezone
import json,subprocess,sys
from legacy import HERE,G1,atomic_json,read_json,digest

def main():
    stage=HERE.parent;r=HERE.parents[2];m=r/'中控/新中控接手_2026-12-01';now=datetime.now(timezone.utc).isoformat()
    source=read_json(HERE/'production/spec.json');state=read_json(HERE/'production/state.json');newcode={p.name:digest(p) for p in HERE.glob('*.py')};start=read_json(HERE/'code_at_pilot_start.json')
    changed=[{'file':k,'pilot_sha256':v,'current_sha256':newcode[k],'status':'SUPERSEDED_CODE_ONLY_DATA_UNCHANGED'} for k,v in start.items() if v!=newcode[k]]
    atomic_json(HERE/'changes.json',{'at_utc':now,'authority':'controller scoped continuation/sparseflags/QC resource repair; data/spec/state/7parts frozen','code_changes_since_pilot':changed,'current':'bounded_store exactordinalflag match + independentrun-scopegeneration + finiteQCmemory/spill/diskguard; publicG2registered;117configsdisabled','history':'code_at_pilot_start.json retained; pilot_receipt data still valid; D oldreadercheck doesnotacceptnewreader','previous_failures':[{'status':'FIXED_VERIFIED','issue':'DuckDB DBAPI fetch_arrow_table unavailable','fix':'to_arrow_table narrow-key bounded conversion','production_read_at_failure':0},{'status':'FIXED_VERIFIED','issue':'G1 ref has no mtime_ns','fix':'size+stored SHA fallback','production_read_at_failure':0},{'status':'FIXED_VERIFIED','issue':'newscope fixture asserted tuple streamkey as string','fix':'assert actual tuplekey fundamentals,1; RG1 only verified'},{'status':'FIXED_VERIFIED','issue':'sparse fixture assumed one output batch across 8192row output RG boundary','fix':'8001flag fixture fits one RG; matched2exactordinals'}]})
    issues=[
      ('G5_FULL_SCOPE','WAIT_SCOPE','26 original RG /3117562rows remain unbuilt; no more source body authorized','new controller authorization + samecontractscopegeneration; keepfirst7parts'),
      ('READER_ACCEPTANCE','PENDING_CONTROLLER','finalreader selfchecks PASS; root receipt G5 accepts data and oldQA, not this finalreader','controller independently accepts final_reader_validation/mechanism_checks/codebindings'),
      ('HOLDINGS_RESOURCE','UNVERIFIED','128MiB/512MiB finite QCbudgets are pilotdefaults, not84m end-to-end proof','per-table narrowkeyestimate/free disk/finite spill authorization'),
      ('TIME_VINTAGE','LOCAL_USE_HOLD','actual published/available unknown NULL; ARsourcefilingdate only; MRretainednotPIT','specific accepted real-vintage route; no guessedtimestamp'),
      ('IDENTITY','CONDITIONAL','snapshot directticker native lookup not completehistoric transition/issuerME evidence','retain candidate/unknown + approved purpose-specific identityroute'),
      ('CONFIG117','NOT_BUILT','field conversion/domain fixtures do not prove table context or source QA; domain tableexecutor disabled','separate source scope + tableadapter verification'),
      ('ACTION_UNITS','LOCAL_USE_HOLD','actions.value and insiders.transactionvalue conversion_confirmed false','clarify economic conversion before economicuse; rawreportedvalue preserved'),
      ('UNKNOWN_RETURNS','OUT_OF_SCOPE','unknown rights/terminal values not solved by shared cleaning; no factor/returns computed','specific wealth/use gates remain'),
      ('RSS','MEASURED_NOT_ENFORCED','bytecache guard is not process RSS limit; pilotmacOSpeak809631744bytes','adjust bounded batch/cache by observed load; no unboundedbudget'),
      ('RAW_CACHE','EXPLICIT_LIMIT','cacheeviction means resolver RawCacheMiss; no implicit originalscan','explicit authorized boundedraw session if needed later'),
    ]
    atomic_json(HERE/'issues.json',{'at_utc':now,'controller_stage5_signoff':None,'issues':[{'id':i,'status':s,'evidence':e,'close_condition':c,'owner':'controller authorization / future scoped implementation'} for i,s,e,c in issues]})
    paths=[Path('/Users/LOCAL_USER/.codex/AGENTS.md'),r.parent/'AGENTS.md',r/'AGENTS.md',r.parent/'总体规划与验收标准.md',G1/'kernel.py',G1/'storage.py',G1/'production/catalog.json',stage/'D_全局财报持仓合同/field_contracts_176.json',stage/'G2_既有行情注册适配_v1/source_descriptor.json',stage/'G2_既有行情注册适配_v1/legacy_stocks.py',r/'研究数据/Sharadar全历史_2026-12-01/clean/fundamentals.audit.json']
    for c in read_json(HERE/'production/catalog.json')['tables'].values():
        if c.get('external_G1_state'):paths.append(Path(c['external_G1_state']))
    for b in read_json(HERE/'config_adoption_checks.json')['source_bindings']:paths.append(Path(b['path']))
    for n in ['G0_G1四表清洗中控验收_v1.json','G2_行情领域适配组件中控验收_v1.json','G5_财报首块独立中控验收_v1.json']:
        paths.append(m/n)
    bindings=[]
    for p in sorted(set(paths)):
        if not p.exists():raise RuntimeError('missing binding '+str(p))
        bindings.append({'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':digest(p)})
    atomic_json(HERE/'input_manifest.json',{'at_utc':now,'inputs':bindings,'source_large_file':{'path':source['source_path'],'inherited_sha256':source['source_file_id'],'current_bytes':Path(source['source_path']).stat().st_size,'current_mtime_ns':Path(source['source_path']).stat().st_mtime_ns,'binding_method':'prior accepted audit digest + currentstat/footer; nofullrehasher nooriginalbody in closeout'},'G2_source_data_binding':'approveddescriptor + controllercoverage receipt/stat; no extra65file rehash or traversal','authorization_evidence':'controllerdelegations in thischat; G0G1/G2/G3/G4/G6signoffs; currentG5onlyRG0; code fixesauthorized separately','no_new_dependency_install':True})
    atomic_json(HERE/'scope_and_handoff.json',{'at_utc':now,'version':'shared-bounded-arrow-2.0-pilot-final-reader-1','status':'PASS_SCOPED_DELIVERY_PENDING_FINAL_READER_CONTROLLER_ACCEPTANCE','production':{'rows':state['committed_rows'],'parts':len(state['committed_parts']),'fields':len(source['fields']),'original_RG':[0],'status':state['status'],'data_controller_receipt':str(m/'G5_财报首块独立中控验收_v1.json')},'read_interface':str(HERE/'public_api.py'),'catalog':str(HERE/'production/catalog.json'),'checkpoint':str(HERE/'production/state.json'),'remaining_rows':source['source_rows']-state['committed_rows'],'remaining_RG':26,'current_scope_generation':'initial spec groups0 only; artificial extensionfixture is not productionauthorization','future_run_scope_fixed_contract_hash':read_json(HERE/'final_reader_validation.json')['fixed_data_contract_sha256'],'tests':{'mechanism':read_json(HERE/'mechanism_checks.json')['tests'],'final_reader':len(read_json(HERE/'final_reader_validation.json')['checks']),'G2':read_json(HERE/'G2_public_validation.json')['tests']},'stage5_overall_signoff':None,'next_stage_permitted':False,'official_state':'controller唯一推进状态.json; this package is technicalhandoff,not formal projectstate','recording':'本目录持久技术日志/问题/绑定；Beaconhealthy telemetrynotsoleledger','model_or_subagent_calls':0,'new_factor_returns_effects':0})
    with (HERE/'operations.jsonl').open('a') as f:
        f.write(json.dumps({'at_utc':now,'event':'final_reader_scope_and_sparse_flags_verified','evidence':['mechanism_checks.json','final_reader_validation.json'],'source_body_reads_at_closeout':0,'state_and_part_mutations':0,'controller_data_receipt':str(m/'G5_财报首块独立中控验收_v1.json'),'finalreader_signoff':'pendingcontroller'},ensure_ascii=False)+'\n')
    files=[]
    for p in sorted(HERE.rglob('*')):
        if p.is_file() and '__pycache__' not in p.parts and p.name!='delivery_manifest.json':
            role='ARTIFICIAL_FIXTURE_NOT_PRODUCTION' if 'test_artifacts' in p.parts else 'PRODUCTION_COMMITTED_WHITELIST_ONLY' if 'production' in p.parts else 'CODE_EVIDENCE_OR_LOG'
            files.append({'path':str(p.resolve()),'relative_path':str(p.relative_to(HERE)),'bytes':p.stat().st_size,'sha256':digest(p),'role':role})
    atomic_json(HERE/'delivery_manifest.json',{'at_utc':now,'version':'shared-bounded-arrow-2.0-pilot-final-reader-1','files':files,'file_count':len(files),'code_sha256':newcode,'self_excluded':True,'production_read_policy':'catalog/state whitelist only; no attemptglob; fixtures not production','controller_signoff':None})
    manifest=read_json(HERE/'delivery_manifest.json');assert all(Path(v['path']).stat().st_size==v['bytes'] and digest(v['path'])==v['sha256'] for v in manifest['files'])
    print(json.dumps({'status':'PASS_LOCAL_MANIFEST','files':len(files),'inputs':len(bindings),'manifest_sha256':digest(HERE/'delivery_manifest.json'),'production_parts':len(state['committed_parts'])}))
if __name__=='__main__':main()
