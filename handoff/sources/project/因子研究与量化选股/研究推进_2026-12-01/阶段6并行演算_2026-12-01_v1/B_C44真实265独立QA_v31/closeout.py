from pathlib import Path
import json,hashlib,os,sys,platform,difflib
H=Path(__file__).resolve().parent;N=H.parent;C=N/'C_REAL价格265共享接入_v44'
r=json.loads((H/'result.json').read_text());s=(H/'independent_qa.py').read_text()
# Preserve the executed source and result. New candidate is NOT rerun against REAL.
t=s.replace("n=pars.get('optInTimePeriod',pars.get('timeperiod'));w=", "n=int(pars.get('optInTimePeriod',pars.get('timeperiod')));w=")
assert t!=s
(H/'independent_qa_candidate_v2.py').write_text(t)
(H/'oracle_parameter_fix.diff').write_text(''.join(difflib.unified_diff(s.splitlines(True),t.splitlines(True),fromfile='executed_v1',tofile='candidate_v2_NOT_RUN_REAL')))
fixture=[]
for val in [30,'30']:
 x=list(range(1,31));n=int(val);out=sum((i+1)*v for i,v in enumerate(x[-n:]))/(n*(n+1)/2)
 fixture.append({'origin':'ARTIFICIAL_PARAMETER_ONLY','n_source':val,'n_interpreted':n,'WMA':out,'pass':out==61/3})
assert all(x['pass'] for x in fixture)
(H/'public_parameter_regression.json').write_text(json.dumps({'status':'PASS_PUBLIC_ONLY_NOT_REAL_RETRY','cases':fixture,'REAL_body_reads':0,'PID':os.getpid(),'actual_exit':0},indent=2))
private=[x for x in r['read_ledger'] if x['class']=='QA_private_packet_single_buffer']
assert len(private)==1 and private[0]['open_count']==1 and private[0]['bytes']==286372
members=json.loads((C/'delivery_manifest.json').read_text())['files'];changed=[]
for e in members:
 p=Path(e['path'])
 # No second body read. Same-buffer initial SHA already verified; final stat detects observed drift.
 old=next(x for x in r['read_ledger'] if x['path']==str(p));
 if p.stat().st_size!=old['bytes']:changed.append(str(p))
assert not changed
summary={'status':'PARTIAL_STRUCTURAL_QA_PASS_NUMERIC_REPRESENTATIVES_INTERRUPTED','controller_manifest_sha256':'43970e7d71ff19d78fca07e35c2389d339c10585ed64c3021361bb8350de1589','producer':{'PID':18316,'session':68033,'actual_exit':0,'private_packet_reads':1,'private_packet_bytes':286372},'independent_QA':{'PID':r['PID'],'native_session':77028,'native_tool_initial':'d71712','native_tool_completion':'f4adf5','actual_exit':1,'private_packet_reads':1,'private_packet_bytes':286372,'Arrow_uses_same_buffer':True,'seconds':r['seconds'],'peak_RSS_bytes':r['peak_RSS_bytes'],'threads':2,'new_source_raw_bucket_reads':0,'real_formula_engine_calls':0,'output_cap_bytes':33554432,'C44_or_public_metadata_read_bytes':sum(x['bytes'] for x in r['read_ledger'] if x['class']!='QA_private_packet_single_buffer')},'completed':{'frozen_C44_members_SHA_size':295,'sources_exact':265,'unique_complete_keys':948,'finite':691,'SOURCE_NULL':257,'locator_rows':17367,'locator_field_scalar_comparisons':277872,'dependency_references_quality_and_identity':532602,'per_row_type_unit_source_project_parameters_clocks':948,'finite_dependency_quality':691,'fixed_seed_output_components':321,'known_findings_before_local_oracle_error':0,'first_SMA_literal_assertion_passed':1},'not_completed':['Remaining independent SMA/WMA/MOM/ROC/EMA/RSI/candle hand-oracle comparisons after first SMA: script parameter TypeError before WMA calculation. No representative numeric artifact was flushed before exception.','Independent certificate export review beyond per-row type/profile/seed checks.','Second final byte-level rebinding was not performed; initial all295 SHA verified and post size check only.','No independent all265 mathematical reproof, arbitrary historical context, full-universe or efficacy acceptance.'],'issue':{'id':'B31-QA-WMA-STRING-PARAM-001','owner':'B_QA','observed':'WMA selected optInTimePeriod is canonical string 30; local hand oracle failed unary minus on str. Not a producer numerical mismatch.','evidence':'result.json traceback; executed independent_qa.py remains unchanged','fix':'candidate_v2 converts the known selected parameter to integer for oracle window indexing; public int/string WMA equivalence fixture passes','REAL_retry':'NOT_EXECUTED; one-read authorization exhausted; no automatic new packet open','status':'PUBLIC_FIX_TESTED_REAL_REMAINDER_PENDING_SCOPE'},'permitted_claim':'Structural/binding/time/quality checks passed in this QA. Full B31 numeric independent QA is PARTIAL; controller acceptance pending.','forbidden_activity_counts':{'IC':0,'labels':0,'backtest':0,'external_send':0,'REAL_to_ARTIFICIAL_conversion':0,'new_math_count':0}}
(H/'review.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2))
print(json.dumps({'PID':os.getpid(),'public_fixture_cases':len(fixture),'status':summary['status'],'actual_exit':0},ensure_ascii=False))
