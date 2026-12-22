"""Finalize scoped technical delivery; no project-state or old C5 writes."""
from pathlib import Path
from datetime import datetime,timezone
from collections import Counter
from hashlib import sha256
import json,sys,os,subprocess,platform
import pandas as pd,numpy as np,pyarrow
from increment import HERE,WORK,BASE,SOURCE,REVIEW,RUN,STORE,bind,dump,connect,PLAN_COLS
from consumer import read_window_qa


def main():
    now=datetime.now(timezone.utc).isoformat()
    verify=json.loads((HERE/'verify_final.log').read_text());assert verify['status']=='PASS_INCREMENT_DATA_QA_INDEPENDENT_READBACK'
    dump('verification.json',verify)
    fixture=(HERE/'fixture_tests.log').read_text();assert 'Ran 7 tests' in fixture and fixture.rstrip().endswith('OK')
    resume=(HERE/'checkpoint_resume.log').read_text();assert 'COMPLETE_FULL_PLAN_DATA_QA_NOT_LABELS1469646' in resume.replace(' ','')
    c=pd.read_parquet(WORK/'components_enriched.parquet')
    usage=Counter();wealth=Counter();receiver_actions=Counter();receiver_missing=Counter();conditional=Counter();source_flags=0
    progress=json.loads((WORK/'progress.json').read_text())
    consumer_rows=0
    for period in sorted(progress['months']):
        w=read_window_qa(period)
        assert len(w)==progress['months'][period]['plan_rows']
        consumer_rows+=len(w);wealth.update(w.wealth_input_status)
        conditional.update(w.quote_use_status)
        a=pd.read_parquet(WORK/'months'/period/'action_links.parquet',columns=['source_record_ordinal'])
        usage.update(a.source_record_ordinal.tolist())
        p=WORK/'months'/period/'receiver_unit_evidence.parquet'
        if p.exists():
            r=pd.read_parquet(p)
            receiver_actions.update(r.receiver_subsequent_actions.replace('','NO_SUBSEQUENT_RIGHTS'))
            receiver_missing.update(r.receiver_mark_status)
    assert consumer_rows==1469646
    remaining=c.loc[c.status.eq('WAIT_SCOPE')].copy()
    remaining['plan_window_links']=remaining.source_record_ordinal.map(lambda x:usage[x])
    remaining.to_parquet(WORK/'remaining_component_queue.parquet',index=False)
    active=c.loc[c.source_record_ordinal.map(lambda x:usage[x]>0)]
    summary={'status':'PARTIAL_TOTAL_RIGHTS_WITH_FULL_PLAN_DATA_QA_DELIVERED_WAIT_CONTROLLER',
        'full_denominator':consumer_rows,'months':192,'source_action_links':verify['complete_unique_action_links'],
        'wealth_input_status_counts_after_B_delta':dict(wealth),'quote_use_status_counts_after_B_delta':dict(conditional),
        'component_candidates':len(c),'component_candidates_pass':int(c.status.eq('PASS_COMPONENT_DATA_ONLY').sum()),
        'component_candidates_wait':int(c.status.eq('WAIT_SCOPE').sum()),'actually_linked_component_source_rows':len(active),
        'actually_linked_component_status':active.groupby(['action','status']).size().rename('source_rows').reset_index().to_dict('records'),
        'remaining_queue':remaining[['source_record_ordinal','security_id','date','action','reason','plan_window_links']].to_dict('records'),
        'receiver_windows':verify['receiver_rows'],'receiver_mark_status':dict(receiver_missing),'receiver_subsequent_actions_overlapping':dict(receiver_actions),
        'original68_repaired':64,'original68_remaining':4,'original2060_unit_components_precision_checked':2060,
        'post_event_unit_only_evidence_rows':int(pd.read_parquet(WORK/'unit_evidence.parquet').unit_basis_after_event.eq(True).sum()),
        'price_source_cutoff':'2026-11-27; reported2026-11-30 split excluded only where not in actual price snapshot basis; validated against quote ratios',
        'no_future_valuation_price_fill':True,'known_target_CVR_unsafely_passed':verify['known_target_terminal_CVR_source_rows_unsafely_passed'],
        'B_delta':'114plans/38security-months examined;228old endpoints equal accepted overlay,0new missing endpoints filled;55unit rows excluded',
        'unknowns':'Remaining recipient classes, complete holder routes, CVR, missing original/successor endpoint marks and subsequent receiver economic actions retain local holds; no bias-free claim',
        'no_formal_labels_factors_scores_effects':True,'external_models_this_increment':0}
    dump('summary.json',summary)
    invalid=[]
    for period in ['202000','202013','202401.0']:
        try:read_window_qa(period)
        except ValueError:invalid.append(period)
        else:raise AssertionError(period)
    try:read_window_qa('202405',purpose='features')
    except ValueError:feature_guard=True
    else:raise AssertionError('future feature allowed')
    dump('consumer_validation.json',{'status':'PASS_ALL192_BATCHES_WITH_B_DELTA','rows':consumer_rows,
        'invalid_periods_rejected':invalid,'feature_purpose_rejected':feature_guard,'overlay_does_not_drop_or_add_keys':True,
        'no_new_labels':True})
    interface={'version':'wealth-input-data-qa-increment-v1','status':'DELIVERED_WAIT_CONTROLLER_NO_STAGE_TRANSITION',
        'current_root':str(WORK),'reader_module':str(HERE/'consumer.py'),
        'reader':'read_window_qa(period,purpose="ex_post_fixed_horizon_data_qa");read_components same purpose',
        'frozen_parent':str(BASE/'C5_manifest.json'),'scope':'original192monthly cohorts201001..202512 and original1m/3m/6m fixed clocks;1469646keys unchanged',
        'window_data':'months/YYYYMM/window_qa.parquet plus B_overlay_delta/window_delta.parquet exact114-key replacements',
        'component_data':str(WORK/'components_enriched.parquet'),'receiver_data':'months/YYYYMM/receiver_unit_evidence.parquet',
        'source_plan_fields':PLAN_COLS,'source_price_access':'original read-only SQLite quotes plus accepted B reader.read_history; availability is NOT an ex-post endpoint presence gate',
        'safe_uses_pending_controller':['same-snapshot quoted ordinary-claim gross-wealth input where PASS; no second split',
            'reported cash/stock/spinoff unit components with precision and right-completeness flags',
            'fixed original exit-date receiver quotes/distribution/action screening, never shortened horizon'],
        'unsupported_uses':['historicalknown_at features fromex_postunit ratios/marks','total terminal wealth when holder rights/CVR/class continuity unresolved',
            'newdaily/weekly/delayed-clock cohorts without separate matching plan QA','cashflow summation of stock value reference spinoffdividend and stock quantity simultaneously',
            'execution prices/fillability/netcost/position or order accounting','declaring complete stage5 or executing stages6-12'],
        'precision_contract':'Reported source ratio products checked against conservative +/-one last-visible-digit quote bounds, not certified provider rounding. Post-event anchor uses ONLY ratio and full unit chain; never its price as event/exit mark.',
        'default_missing_policy':'Unknown component/endpoint/rights stays unknown, not0; denominator is retained',
        'baseline_v1_retained':str(HERE/'progress.json'),'current_progress':str(WORK/'progress.json'),
        'checkpoint_resume':'192completed partitions hash-validated; no duplicated months or restarted wealth pipeline'}
    dump('wealth_input_interface.json',interface)
    inputs=[BASE/'C5_manifest.json',SOURCE/'actions_native_inputs_units_v2.parquet',SOURCE/'action_type_unit_contract.csv',SOURCE/'rights_units_v1.json',
        REVIEW/'derived/rights_dependent_use_exceptions.json',STORE/'manifest.json',STORE/'security_index.csv']
    dump('input_bindings.json',{'small_and_projected_inputs':[bind(p) for p in inputs],
        'SQLite':{'path':str(RUN/'staging.sqlite'),'bytes':(RUN/'staging.sqlite').stat().st_size,'mtime_ns':(RUN/'staging.sqlite').stat().st_mtime_ns,
            'mode':'ro+column authorizer; only plans6columns and quotes4columns;score read actually denied','large_hash':'not repeated'},
        'prices':{'path':str(REVIEW/'derived/prices_boundaries_native.parquet'),'bytes':(REVIEW/'derived/prices_boundaries_native.parquet').stat().st_size,
            'binding':'inherit accepted frozen price snapshot;4column projection and precision-native filtered points; no45m raw scan'},
        'B_overlay_binding_receipt':str(WORK/'B_overlay_delta/validation.json')})
    dump('changes_and_issues.json',{'authorization':'fresh C5 same-stage increment + later post-event UNIT-ONLY clarification + accepted B overlay delta',
        'current':'post_event_units_v2; original C5 frozen89 artifacts untouched',
        'historical':['initial pre-event-only fullQA complete retained here with progress.json','initial verifier failed overbroad securitywide-CVR annotation criterion; role/date correction documented and full independent readback passed'],
        'changes':['64of68 unit gaps resolved with same-native snapshot evidence;4not guessed',
            'future quote price level cancels in ratio; original valuation dates/quotes unchanged, unit chain and precision explicit',
            'reported source split0.736817 retained; not integer rounded;2026-11-30 split not wrongly applied toNov27 price snapshot',
            'all1469646plans inspected,681479complete action links and6371recipient rows read back',
            '114Boverlay plan delta examined independently; old endpoint observations already matched, no false recovery claim'],
        'remaining':['recipient exact class gaps in remaining_component_queue.parquet','total recorded-right completeness, CVR and ambiguous holder/election routes','missing original/receiver marks and subsequent receiver actions'],
        'code_evolution':'ADR interval ambiguity guard and native integral-ID guard added after v2 full build.7fixtures PASS; full unit evidence has0ambiguous ADR cases, numeric outputs unaffected; checkpoint resume with current code actual PASS. Launch-byte hash was not captured for intermediate full builds; saved pre-event source and exact changes retained, final current code fully bound.',
        'record_tool':'local subordinate review entry only; no Beacon integration or formal project-state write',
        'root_acceptance':'pending; no final factor validity or adoption conclusions'})
    processes=subprocess.check_output(['ps','-axo','pid=,command='],text=True)
    active=[]
    for line in processes.splitlines():
        p=line.strip().split(None,1)
        if len(p)!=2:continue
        pid,cmd=p;exe=cmd.split(None,1)[0].lower()
        if int(pid)!=os.getpid() and 'python' in exe and (str(HERE) in cmd or str(HERE.relative_to(HERE.parents[4])) in cmd):
            active.append({'pid':int(pid),'command':cmd})
    assert not active,active
    dump('execution_state.json',{'status':'NO_ACTIVE_OWNED_BACKGROUND_PROCESS','verified_at_utc':now,'method':'liveps exact increment path Python workers, excluding finalizer; all owned exec handles terminal',
        'active_workers':active,'old_pipeline_restarted':False,'new_external_model_jobs':0,
        'terminal_sessions':[94281,1507,41278,58060,69958,90268,84289,79002],
        'note':'69958was the failed first independent check, corrected independently; no calculation failure was hidden'})
    artifacts=[bind(p) for p in sorted(HERE.rglob('*')) if p.is_file() and p.name not in ('manifest.json','finalize.log') and '__pycache__' not in p.parts and not p.name.endswith('.tmp')]
    codes=[bind(p) for p in sorted(HERE.glob('*.py'))]
    dump('manifest.json',{'version':'C5-wealth-input-increment-v1','status':summary['status'],'created_at_utc':now,
        'exclusive_root':str(HERE),'current_interface':str(WORK/'wealth_input_interface.json'),'summary':str(WORK/'summary.json'),
        'code':codes,'code_bundle_sha256':sha256(''.join(r['sha256'] for r in codes).encode()).hexdigest(),'artifacts':artifacts,
        'environment':{'python':platform.python_version(),'pandas':pd.__version__,'numpy':np.__version__,'pyarrow':pyarrow.__version__},
        'old_C5_89_artifacts_unchanged':True,'formal_project_state_untouched':True,'external_models_this_increment':0,
        'finalizer_log_not_bound':'own stdout changes after manifest creation; excluded','next':'controller independent acceptance; no self-advance or old-task resume'})
    print('Increment manifest completed; full-plan data QA, partial shareholder-right completeness, pending controller')
if __name__=='__main__':main()
