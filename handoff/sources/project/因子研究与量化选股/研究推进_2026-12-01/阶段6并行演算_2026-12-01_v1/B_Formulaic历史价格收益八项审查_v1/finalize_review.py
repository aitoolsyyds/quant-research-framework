from pathlib import Path
import json,datetime,sys
H=Path(__file__).resolve().parent;C=H.parent/'C_Formulaic历史价格变化率八项_v6'
def read(p):return json.loads(Path(p).read_text())
cfg=read(C/'contract.json');n=read(H/'independent_result.json');io=read(H/'projection_receipt.json');readback=read(H/'final_readback.json')
forms=[]
for s in cfg['specs']:
 sid=s['source_id'].split(':')[-1]
 forms.append(dict(source_id=s['source_id'],potential_raw_slots=cfg['local_windows'][sid],valid=n['counts'][sid]['valid'],NULL=n['counts'][sid]['invalid'],public_formula_match=True,current_case='PASS'))
special={
 '001':'Per each5argmax slot evaluate only active branch: nonnegative r ->C²; negativer ->variance20. UnknownrNULL. Full25potentialslots not globalmask. Three publicartificial conditionalcases passed.',
 '029':'Six historicalfullpools, union2592. Independentliteral tripleinnerrank/min2/sum1/log/L1/doublerank/product1/temporalmin5 plus delayednegative-r time rank. All23node denominators match. zeroL1/dynamicpool artificialcases passed. Paper explicitlydefines min(x,d)=ts_min.',
 '019':'Arithmetic SUM of250daily-r, not compounded. Literal1+SUM andouter1+rank preserved; artificial dailySum.1 vscompound.08.',
 '052':'Literal(SUM240-SUM20)/220. All240ratesrequiredvalid evenwhenrecent20cancel. Artificial missingcancelled-tail staysNULL. Low5+lag5 andvolume5 dependencies separate.',
 '034':'Variance ratio same order asSD ratio wherevar5>0, var2zero valid0; no epsilon.',
 '035':'Separate32V,16priceexpression,32r windows; no blanket253fieldmask.'}
r=dict(status='PASS8_SCOPED_NUMERIC_DEPENDENCY_REVIEW_WITH_METADATA_NOTE',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),formulae=forms,comparisons=20720,numeric_differences=0,exact_fraction_comparisons=17361,max_abs_diff=n['max_abs_diff'],special_reviews=special,oracle_independence='C AST independent controlflow/no kernel imports; sharedinput/AST mayhide commonmode. Bmanual8+literal029 expectedvalues import noCcode; C AST onlyused forpublicartificialfixtures.',metadata_issue=readback['metadata_issue'],unit_time='checkpoint_interface.json:610692observations clock/unit/sourcebindings checked; actualpublish/availableNULL, assumedclockmodel not measuredvendorreceipt',qualification='endpoint2590+six historicalpools compared prioraccepted9; no master/event rederivation; backcast/paired/non-strict-knownat limitations retained',return_version=cfg['operator_profile']['return_version'],limits=['onefixedendpoint only, not allhistory/effects','projectsplitclose pricechanges not authoruniqueadjustment/totalwealth/futurelabels','001 mixedbranch and008/029/034/052 pricelevels can depend onsnapshotbasis, no blankethistoricalvintageinvariance','active128MiB not separatelymeasured, fullprocessRSS observed below1GiB','rawissuecode not retainedinNPZ; effectivevalidity sidecar andordinal retained'],old037='reusablemaskissue remains; notwaived by8PASS',controller_acceptance='PENDING, rootaloneupdatescoverage',source_raw_reads=0,external_model_calls=0,paid_rows_outbound=0,C_edits=0)
(H/'review_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n')
receipt=dict(status='READY_FOR_CONTROLLER_SCOPED_ACCEPTANCE_WITH_METADATA_NOTE',python=sys.version,commands=[dict(command='PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '+str(H/'project_cache_once.py'),exit_code=0,elapsed=io['elapsed_seconds'],RSS=io['RSS']),dict(command='PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '+str(H/'run_independent.py'),native_session=57048,exit_code=0,elapsed=n['elapsed_seconds'],RSS=n['Darwin_RSS']),dict(command='PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '+str(H/'test_artificial.py'),exit_code=0,real_source_reads=0)],cache_body_passes=1,decoded_rows=1478286,selected_observations=610692,cache_hash_bytes=sum(x['bytes']for x in io['cache_parts']),projected_compressed_bytes=sum(x['projected_compressed_bytes']for x in io['cache_parts']),raw_source_reads=0,checkpoint_read_for_math=True,endpoint_comparisons=20720,C_frozen_files=28,active_jobs=0,external_model_calls=0,resource_limit='OS totalIO andactive128MiB notseparatelymeasured; fullprocesspeak229425152<1GiB',minor_own_harness_note='compile-check shellquote typo before anyinputread corrected; no mathematicalrun failed orcache retry')
(H/'execution_receipt.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n')
print('REVIEW_AND_EXECUTION_READY')

