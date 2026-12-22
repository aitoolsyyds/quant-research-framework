"""Finalize only C5 technical records; no project-state write and no research run."""
from pathlib import Path
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
from hashlib import sha256
import sys,json,platform,subprocess
import pandas as pd,numpy as np,pyarrow as pa
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from build_c5 import ROOT,BOARD,SOURCE,AUDIT,write_json,binding

def main():
    now=datetime.now(timezone.utc).isoformat()
    components=pd.read_parquet(HERE/'data/converted_cash_stock_components.parquet')
    missing=components.loc[components.component_status.eq('WAIT_SCOPE')].copy()
    missing['required_patch']=np.where(missing.missing_reason.eq('MISSING_RECEIVING_NATIVE_CLASS'),
        'Provide sourced native receiving SHARE CLASS and listing unit; never infer from current ticker',
        'Provide exact event-day receiving-class same-snapshot close/closeunadj, or proven earlier unchanged unit segment; no forward quote fill')
    missing.to_parquet(HERE/'data/component_repair_queue.parquet',index=False)
    # Keep the complete historical denominator even for no convertible component.
    windows=pd.read_parquet(HERE/'data/window_dispositions.parquet')
    coverage=pd.read_parquet(HERE/'data/component_window_coverage.parquet')
    joined=windows.merge(coverage,on=['period_id','security_id','horizon_id'],how='left',validate='one_to_one')
    for col in ['components','converted_components','missing_components']:joined[col]=joined[col].fillna(0).astype('int64')
    joined['total_wealth_released']=False
    joined.to_parquet(HERE/'data/window_applicability.parquet',index=False)
    review_files=['claude_review_raw.json','claude_review_followup_raw.json','claude_review_final_raw.json']
    reviews=[]
    for name in review_files:
        path=HERE/name
        if not path.exists():raise ValueError('final native review not yet collected')
        r=json.loads(path.read_text());result=r['result']
        trace=result.get('tool_trace',[])
        assert r['status']=='completed' and r['exit_code']==0 and result.get('text','').strip()
        assert result['native_session_id']=='4904a34a-56e3-4ecd-9175-ab2fab76d6c4'
        for action in trace:
            assert action['tool']=='Read' and action['completed'] and not action.get('is_error',False)
            assert Path(action['input']['file_path']).resolve().parent==HERE/'public_review'
        assert not result.get('permission_denials',[])
        reviews.append({'receipt':str(path),'job':r['job'],'native_session_id':result['native_session_id'],
            'requested_model':r['model'],'observed_models':result.get('observed_models',[]),'read_count':len(trace),'scope':'STATIC_PURE_CODE_AND_ARTIFICIAL_FIXTURES_ONLY'})
    write_json('review_adoption.json',{'status':'ISSUES_COLLECTED_FIXED_AND_LOCALLY_REGRESSED_NOT_AUTOMATIC_ACCEPTANCE',
        'reviews':reviews,'adopted':[
         {'id':'I1','action':'ASCII-only native ID/date','evidence':'test_adapter.py:test_ascii_id_and_numeric_parser'},
         {'id':'I2','action':'Reject underscores/non-ASCII numeric text; keep valid ASCII scientific notation','evidence':'all563267 real dividend strings parsed; parser fixture regression'},
         {'id':'S1','action':'Pure cash arithmetic has required explicit flags; real case validates actual primary hash, native ID/event/snapshot, exact target quote and complete cash-only evidence','evidence':'test_data_consumer.py and3 real fixed6m cases'},
         {'id':'A','action':'Dividends reconciled by dated amount multiset; event-day/post-event distributions rejected','evidence':'test_dividends_reconcile'},
         {'id':'B','action':'Actual pre-event quote native/date/snapshot/close/closeunadj bound and basis_at applied','evidence':'test_actual_target_anchor_and_terminal_binding; native store point source rows in real_numeric_cases'},
         {'id':'C','action':'Unit acceptance exact enumeration; FAILED suffix rejected','evidence':'test_actual_target_anchor_and_terminal_binding'},
         {'id':'D','action':'One acquisitionby, optional one delisted, same reviewed last-trade date; cash date bound to last-trade/completion','evidence':'last-trade and primary completion may differ; legitimate3cases pass'},
         {'id':'S3','action':'Caller must establish action-row completeness; full raw source rows selected in IO adapter','evidence':'143557 source-ordinal interval links checked'}],
        'retained_nonblocking':[
         'Missing schema keys fail closed with KeyError; source schema checked globally rather than accepting partial dicts.',
         'not_additive_cash_or_security is a non-distribution flag, not a full holding-window approval.',
         'Source dictionary hash pins full typed signatures; ordinary metadata needs no new per-event legal certification.',
         'Native review did not inspect IO/private real data; actual source bindings and numeric comparisons are local Codex checks.'],
        'final_static_text_source':str(HERE/'claude_review_final_raw.json'),
        'last_review_additional_findings':[
            {'id':'FINAL-1','decision':'Native last-trade row ordinal/date bound separately to primary completion; changing completion without the reviewed link rejects. No universal one-session legal rule introduced. Actual3cases checked at IO.'},
            {'id':'FINAL-2','decision':'Post-last-trade dividend rejects pending explicit entitlement review; regression included.'},
            {'id':'FINAL-3','decision':'Source dictionary explicitly identifies spinoff contra as spun-off company. Receiver native class must equal source contra_permaticker and differ from target; self/mismatch regressions added.'}],
        'last_review_scope':'Last native review returned ISSUES, corrected by Codex and actual local tests; no claim that model reviewed the final post-correction bytes'})
    issues=[
     {'id':'C5-FULL-RIGHTS','status':'WAIT_SCOPE','severity':'material_local_use_gap','scope':'Full terminal wealth in original33770 isolated windows','fact':'Converted components are not proof of complete holder rights; elections, CVR, SPAC continuity and other claims are not zero.','evidence':'data/window_applicability.parquet','release':'Event/holder-route evidence, unit/quantity mapping and original fixed-exit marks with all other rights reconciled; controller independent acceptance'},
     {'id':'C5-COMPONENT-BASIS','status':'WAIT_SCOPE','severity':'material_component_gap','source_rows':len(missing),'by_action':missing.action.value_counts().to_dict(),'evidence':'data/component_repair_queue.parquet','release':'Sourced native receiving class and appropriate same-snapshot event unit quote/unchanged prior segment; no future price fill'},
     {'id':'C5-OTC-TERMINAL','status':'WAIT_SCOPE','severity':'material_local_use_gap','fact':'28627 isolated windows lack exact original-class exit quote; this alone is not zero or necessarily lack of successor economic value. 492delisted windows retain exact exit quotes but entitlement still needs explanation.','evidence':['validation.json','terminal_boundary_checks.json'],'release':'Correct successor/right or OTC exact-horizon mark; known cancellation date may establish common-zero only when effective, not at venue departure'},
     {'id':'C5-EVENT-TIME','status':'CONDITIONAL_LIMITATION','severity':'use_specific','fact':'Provider warehouse/last-trade dates differ from primary completion and disclosure times; snapshots are ex-post, not point-in-time announcement feeds.','evidence':'real_numeric_cases.json','release':'Feature uses require a separately accepted known_at route; this task only provides data QA'},
     {'id':'C5-TRACE-MULTIPLICITY','status':'OBSERVED_PRESERVED','severity':'trace_only_current_scope','fact':'8prior normalized route links have multiplicity2 versus1 native source row;5cash and3stock. Unique window sets match14713 and5229. No old label/status was changed; normalized-route duplication cause not asserted.','evidence':'data/prior_trace_multiplicity_difference.csv'},
     {'id':'C5-JSON-BOOL','status':'CLOSED_LOCAL','severity':'engineering','fact':'numpy scalar serialization and pandas bool/nullable bool readback issues fixed. JSON serialized before atomic replace; unsupported objects preserve previous receipt.','evidence':['serialization_regression.json','independent_verification_final.json']},
     {'id':'C5-ACCEPTANCE','status':'PENDING_CONTROLLER','severity':'scope_boundary','fact':'C5 execution delivery only, no stage5 overall PASS, new labels release, efficacy or adoption claim.','evidence':'C5_manifest.json'},
     {'id':'C5-BEACON','status':'NOT_CONFIGURED_IN_THIS_TASK','severity':'recording_integration','fact':'User supplied installed Beacon governance entry; C5 makes no installation absence claim and no project integration/Hook claim. Subordinate local review index only, formal project state stays with controller.','evidence':'README.md'}]
    write_json('issues.json',{'created_at_utc':now,'issues':issues})
    commands=[
      {'command':str(ROOT/'.venv-qlib/bin/python')+' -B '+str(HERE/'build_c5.py'),'actual_final_log':'build_attempt_08.log','exit_code':0,'scope':'source annotations/window data QA plus3cash cases; earlier attempts preserved'},
      {'command':str(ROOT/'.venv-qlib/bin/python')+' -B '+str(HERE/'build_components.py'),'actual_final_log':'components_attempt_04.log','exit_code':0,'scope':'2128cash/stock/spinoff component source rows'},
      {'command':str(ROOT/'.venv-qlib/bin/python')+' -B '+str(HERE/'check_metadata_cases.py'),'actual_final_log':'metadata_cases.log','exit_code':0,'scope':'21local numeric data QA cases'},
      {'command':str(ROOT/'.venv-qlib/bin/python')+' -B -m unittest discover -s '+str(HERE/'public_review')+' -v','actual_final_log':'behavior_tests.log','exit_code':0,'tests':28,'scope':'artificial fixtures only'},
      {'command':str(ROOT/'.venv-qlib/bin/python')+' -B '+str(HERE/'verify_c5.py'),'actual_final_log':'independent_verification_final.log','exit_code':0,'scope':'full-source preservation/links,2060Decimal component checks and real unit references'},
      {'command':'python3 /Users/LOCAL_USER/.codex/skills/local-agent-router/scripts/dispatch.py result --job '+reviews[-1]['job'],'receipt':review_files[-1],'scope':'read-only exact native session; no raw data shared'}]
    write_json('commands.json',{'commands':commands,'reproduction_note':'All scripts write only this exclusive C5directory. Previous output versions/logs remain in scope; do not run old factor/wealth pipeline. Native review needs explicit model-task authority and is not part of data reproduction.'})
    changes=[
     {'change':'Initial root draft copied read-only; no overwrite','evidence':'*.source.txt + task_scope.json'},
     {'change':'Attempt1 owned PID86220 SIGTERM143: replace per-cell Arrow string mutation with batched values','evidence':'build_attempt_01_stop.json; build_c5.attempt_01.py.txt'},
     {'change':'Attempt2 fails bool object→parquet bool type; explicit bool cast added','evidence':'build_attempt_02.log; build_c5.attempt_02.py.txt'},
     {'change':'Attempt3 source/interval scope PASS but cash sample selection incorrectly limited to unit-error windows, realcashcases0; corrected original3fixed-plan inputs','evidence':'validation.json.attempt_03.txt; original status manifest bindings'},
     {'change':'Attempt4 nullable quote flag nan/None readback; cast explicit pandas nullable bool','evidence':'build_attempt_04.log; build_c5.attempt_04.py.txt'},
     {'change':'Attempt5 rejects missing native cash rows; legitimate primary-evidence cases supported without inventing cash rows or value0','evidence':'build_attempt_05.log; reviewed_code_v2; real_numeric_cases.json'},
     {'change':'Native Claude issues reproduced and code/fixtures revised; final real cases use native point quote and bound primary source','evidence':'claude_findings_reproduction_before.json; review_adoption.json; build_attempt_08.log'},
     {'change':'Actual units cash1490 stock474 spinoff96 converted,68remain typed component gaps; exact original fixed-exit conditional stock marks retained','evidence':'component_conversion_validation.json; data/component_repair_queue.parquet'},
     {'change':'Current global AGENTS supersedes prior text; valid school accountflii0043, C5noGoogle operation. Local stable human review entry added; no Beacon integration expansion','evidence':'README.md; governance_read_receipts.json'}]
    (HERE/'change_log.jsonl').write_text(''.join(json.dumps({'recorded_at_utc':now,'actor':'C5 execution chat','authorization':'fresh controller C5 stage5 delegation; later user AGENTS replacement',**c},ensure_ascii=False)+'\n' for c in changes))
    governance=[ROOT/'AGENTS.md',Path('/Users/LOCAL_USER/.codex/AGENTS.md'),BOARD/'AGENTS.md',ROOT/'总体规划与验收标准.md']
    governance += [BOARD/'中控/新中控接手_2026-12-01'/n for n in ['新流程阶段标准_v2.json','推进状态.json','问题台账.json']]
    write_json('governance_read_receipts.json',{'role':'read only; hashes bind current inputs, not acceptance or automatic adoption','sources':[binding(p) for p in governance],
        'latest_user_replacement_read':True,'Beacon_reference':'/Users/LOCAL_USER/Documents/项目/AI应用产出/全局项目治理/审阅与验收/Beacon本机配置与验收.md; relevant only if later configuration/integration task authorized; C5does not configure it'})
    for name,digest in json.loads((HERE/'task_scope.json').read_text())['source_draft'].items():
        assert binding(AUDIT/name)['sha256']==digest
    import os
    process_text=subprocess.check_output(['ps','-axo','pid=,ppid=,command='],text=True)
    active=[]
    for line in process_text.splitlines():
        parts=line.strip().split(None,2)
        if len(parts)!=3:continue
        pid,parent,command=parts
        executable=command.split(None,1)[0].lower()
        if int(pid)!=os.getpid() and (str(HERE) in command or str(HERE.relative_to(ROOT)) in command) and 'python' in executable:
            active.append({'pid':int(pid),'ppid':int(parent),'command':command})
    assert not active, active
    native_processes=[]
    for receipt in review_files:
        r=json.loads((HERE/receipt).read_text());pid=r['child_pid']
        observed=subprocess.run(['ps','-p',str(pid),'-o','pid=,ppid=,command='],text=True,capture_output=True)
        native_processes.append({'recorded_pid':pid,'job':r['job'],'terminal_state':r['status'],
            'live_ps':observed.stdout.strip(),'same_native_job_active':False if not observed.stdout.strip() else 'requires ownership check'})
    assert not any(x['live_ps'] for x in native_processes),native_processes
    write_json('execution_state.json',{'checked_at_utc':now,'scope':'C5 owned tasks only',
        'status':'NO_ACTIVE_OWNED_BACKGROUND_PROCESS','method':'live ps process command scan for exact exclusive C5root Python workers, excluding this finalizer; recorded3native childPIDs independently checked absent',
        'active_C5_python_workers':active,'native_jobs':native_processes,
        'closed_exec_sessions':[{'session':66541,'entry':'build_c5.py attempt8','exit_code':0},{'session':81527,'entry':'build_components.py attempt4','exit_code':0},{'session':61660,'entry':'verify_c5.py final','exit_code':0}],
        'no_old_task_resumed':True})
    code=[binding(p) for p in sorted([*HERE.glob('*.py'),*(HERE/'public_review').glob('*.py')])]
    artifacts=[binding(p) for p in sorted(HERE.rglob('*')) if p.is_file() and p.name not in ('C5_manifest.json','finalize.log') and '__pycache__' not in str(p) and not p.name.endswith('.tmp')]
    write_json('C5_manifest.json',{'version':'C5-action-rights-data-v1','status':'PARTIAL_DELIVERED_WAIT_CONTROLLER_ACCEPTANCE',
        'created_at_utc':now,'created_at_melbourne':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
        'excluded_mutable_runtime_log':'finalize.log is the finalizer own stdout; excluded to avoid hashing before its final print. Earlier pre_log_binding_fix manifest is historical only.','exclusive_root':str(HERE),'formal_project_status_untouched':True,'old_frozen_sources_untouched':True,
        'environment':{'python':platform.python_version(),'pandas':pd.__version__,'numpy':np.__version__,'pyarrow':pa.__version__},
        'input_binding_receipt':str(HERE/'input_bindings.json'),'code':code,
        'code_bundle_sha256':sha256(''.join(x['sha256'] for x in code).encode()).hexdigest(),
        'artifacts':artifacts,'before_after':{'source_action_rows':[723993,723993],'action_types':[64,64],'original_isolated_windows':[33770,33770],'source_rows_removed':0,'raw_values_or_units_changed':False},
        'passed_local':['all source columns preserved','64typed action routes','2060component units with independent Decimal checks','28artificial boundary tests','3verified cash fixed6m local cases','21survivor metadata local numeric cases','12terminal date-boundary cases'],
        'partial':['68receiving unit/class gaps','unknown/conditional complete holder rights and fixed-horizon successor wealth'],
        'not_run':['new factors or scores','IC or group studies','backtest','old full wealth or label restart','Notion/Drive writes','browser','paid API/model credits'],
        'native_review_registry':reviews,'next_action':'Controller independently accepts/returns within stage5; no self-transition or old task resumption'})
    print('C5 manifest written; PARTIAL data applicability, local checks PASS, pending controller')
if __name__=='__main__':main()
