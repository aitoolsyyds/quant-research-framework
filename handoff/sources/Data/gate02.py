"""Four separate, immutable *negative* decisions. No publisher entries, lists, orders or predictions."""
from windowproof02 import *
from currentplan02 import plans
from anchors02 import compute
from leaf02 import OFF
from copy import deepcopy
import argparse

LINES=('long','short')
MODES=('historical','current')
AREA=DATA/'assessment'
def boundary(src):
    for name in ['gate02.py','handoff.py','leaf02.py','prepare.py','archive02.py','source02.py','joint02.py','riskv2_02.py']:
        src.code(name)
    src.pin(DATA/'02-scope-v1.md',SIDE)
    src.pin(MVP/'Framework/01-scope-v1.md',CONTRACT)
    permit(src.read(DATA/'personal-scope.json',PLAN),src.read(DATA/'entitlement-personal.json',RIGHTS))
    conditions=src.read(DATA/'provider-boundary.json',POLICY)
    require(not conditions['access']['automatic_use_allowed'] and conditions['recovery']['active_request_quota']==0,'permission recheck')
    return src.read(MVP/'Framework/scope-readback-v1.json',SC)
def freeze(mode,lane,definition,coverage,extra):
    reasons=['no_signal_rights','no_timely_security_universe','unproven_first_public_and_first_receipt',
             'action_history_and_exit_rights_unverified','risk_asof_not_available']
    if mode=='current':
        reasons.extend(['incomplete_price_receipts','older_master_and_actions','directory_after_cutoff','session_basis_unconfirmed'])
        if not coverage['before_first_open']:reasons.append('decision_window_missed')
    else:
        reasons.extend(['retrospective_vintages_only','price_identity_or_window_gaps','no_verified_historical_completion'])
    return dict(schema='02-disposition/1',version='20261222.1',market='XNAS',share_class='common stock',
        scope=mode,lane=lane,method=definition,direction='higher_first',assessment='not_issued',
        permissions=OFF,model_validation='unvalidated',evidence_grade='C_diagnostic_only',
        sources_for_ranking=[],contract={'publisher':SIDE,'receiver':CONTRACT,'joint_plan':SC},
        eligibility_documented_for_selection=0,qualified_universe_count=None,candidate_count=None,
        first_public_at=None,first_received_at=None,source_available_at=None,actual_signal_at=None,
        effective_from=None,actual_expiry=None,supersedes=None,withdrawn_at=None,release_id=None,
        missing=reasons,holding='unknown',exit='unknown',no_candidates_result=False,
        withdrawal='No signal release exists. Reject on missing or altered input, expiry, revocation or publisher change. Reassessment and receiver review are independent.',
        usage='Read the deficiencies only. No score or empty list. The clock is a plan. Do not re-use a prior signal.',
        licence_sha256=RIGHTS,source_boundary_sha256=POLICY,observations=coverage,**extra)
def prepare_mode(mode):
    personal_checks()
    documents={}
    if mode=='historical':
        src,groups,detail,times,_=calculate()
        cfg=boundary(src)
        a,anchors=compute()
        for path,h in a.pins.items():
            require(src.pins.setdefault(path,h)==h,'evidence conflict')
        dem=src.read(DATA/'diagnostics'/json.loads((DATA/'diagnostics/current.json').read_bytes())['manifest'],DKEY)
        documents['events.json']=encode(anchors)
        documents['first-receipt.json']=encode(times)
        for lane in LINES:
            t=groups[lane]
            lines=detail[lane]
            old=dem['summary']['lines'][lane]
            require(t['denominator']==old['counts'] and t['required_price_days']==cfg['lines'][lane]['sessions'],'field contract')
            require(sum(bool(v.get('prior_single')) for v in lines)==old['counts']['single'] and
                    sum(bool(v.get('prior_common')) for v in lines)==old['counts']['common'],'lineage')
            require(t['findings']['prior_screen_zero']==(41 if lane=='long' else 4) and
                    t['daily_positive_in_screen']+t['findings']['prior_screen_zero']==old['counts']['single'],'volume scope')
            t['integer_volume_in_daily_screen']=sum(bool(v.get('prior_single')) and v['bars']['integer_and_positive']==t['all_days_to_observation'] for v in lines)
            t['formula_sessions_in_screen']=old['counts']['single']
            t['diagnostics_row_file_sha256']=dem['files'][lane+'.json']
            t['symbol_match_is_provisional']=True
            documents[lane+'-keys.json']=encode(dict(lane=lane,scope='observation IDs plus outside keys',records=lines))
            extra=dict(keys_sha256=sha(documents[lane+'-keys.json']),diagnostics=DKEY,eligibility_interval='[start,end)',
                basis='USD per share, split adjusted OHLCV. closeadj adds distribution and spinoff adjustments. Adjusted volume can be fractional. No rounding.',
                vendor_version=SNAP,firm_events=sha(documents['events.json']),times=sha(documents['first-receipt.json']))
            documents[lane+'.json']=encode(freeze(mode,lane,t['contract'],t,extra))
    else:
        src=Sources()
        cfg=boundary(src)
        m,mp=get_parent(src,'current_check',CURRENT)
        t=src.read(mp.with_name('freshness.json'),m['files']['freshness.json'])
        require(t==m['summary'] and not t['outcomes_read'] and not t['post2020_price_rows_read'],'metadata scope')
        groups=plans(src,t)
        for lane in LINES:
            g=groups[lane]
            require(g['directory_after_cutoff'] and len(g['absent_from_11_day_receipt'])==(12 if lane=='long' else 3),'receipt scope')
            extra=dict(quoted_prices_read=False,returns_read=False,freshness=CURRENT,receipt_as_of=t['captured'],
                directory_coverage=t['classification']['exclusive_counts'],symbol_only_agreements=t['classification']['subset_counts'])
            documents[lane+'.json']=encode(freeze(mode,lane,cfg['lines'][lane]['plan'],g,extra))
    return src,documents
def validate(mode,lane,raw):
    t=json.loads(raw)
    require(raw==encode(t) and t.get('scope')==mode and t.get('lane')==lane and t['assessment']=='not_issued','decision')
    for k in ['candidate_count','qualified_universe_count','first_public_at','first_received_at','source_available_at','actual_signal_at',
               'effective_from','actual_expiry','withdrawn_at','supersedes','release_id']:
        require(t[k] is None,'spurious decision: '+k)
    require(not set(t).intersection({'positions','orders','candidates','scores','rows','returns'}) and not t['no_candidates_result'],'empty list')
    require(t['permissions']==OFF and not any(t['permissions'].values()) and t['holding']==t['exit']=='unknown' and
      t['contract']==dict(publisher=SIDE,receiver=CONTRACT,joint_plan=SC) and t['licence_sha256']==RIGHTS and t['source_boundary_sha256']==POLICY,'scope')
    require(t['missing'] and t['sources_for_ranking']==[] and t['eligibility_documented_for_selection']==0 and t['model_validation']=='unvalidated','basis')
    c=t['observations']
    ny,utc_times=c['local'],c['utc']
    keys=('cutoff','signal','action','end') if mode=='historical' else ('cutoff','planned_lock','action','deadline')
    values=[et(ny[k]) for k in keys]
    require([str(x.utcoffset()) for x in values]==[str(datetime.fromisoformat(ny[k]).utcoffset()) for k in keys],'wrong zone')
    require(values==[et(utc_times[k]) for k in keys] and values[0]+timedelta(seconds=1)==values[1]<values[2]<values[3],'decision clock')
    if mode=='historical':
        require(values[3].year<=2020 and c['actual_signal'] is None and c['findings']['clock_verified']==0 and c['gate']=='blocked','archive')
    else:
        require(c['candidate_count'] is None and c['validated_signal_time'] is None and t['quoted_prices_read'] is t['returns_read'] is False,'current access')
    return t
def materialize(mode,commit):
    src,docs=prepare_mode(mode)
    for lane in LINES:validate(mode,lane,docs[lane+'.json'])
    core=dict(schema='02-deficiency-record/1',scope=mode,files={k:sha(b) for k,b in docs.items()},
              allowed_uses=['local_gap_review'],status='not_issued',inputs=src.pins,permission=OFF)
    target=AREA/(mode+'-'+sha(encode(core))[:20])
    verify_sources(src.pins)
    with locked(MVP,True):
        if commit:check_path(AREA,DATA).mkdir(exist_ok=True)
        check_path(target,DATA)
        if commit and not target.exists():
            with tempfile.TemporaryDirectory(dir=AREA,prefix='.02-') as temp:
                stage=Path(temp)
                for n,b in docs.items():put(stage/n,b)
                put(stage/'manifest.json',encode(dict(core,checked=utc())))
                verify_sources(src.pins)
                sync(stage)
                stage.rename(target)
                sync(AREA)
        require(target.is_dir() and {v.name for v in target.iterdir()}==set(docs)|{'manifest.json'},'missing verification archive')
        doc=check_path(target/'manifest.json',target)
        actual=json.loads(doc.read_bytes())
        require(encode(actual)==doc.read_bytes() and bool(et(actual.pop('checked'))) and actual==core,'manifest')
        for name,val in docs.items():require(check_path(target/name,target).read_bytes()==val,'content drift '+name)
        print(mode,target.name,digest(doc),len(src.pins))
        for lane in LINES:
            c=json.loads(docs[lane+'.json'])['observations']
            print(lane,{k:c[k] for k in ('zero_volume_days_in_screen','daily_positive_in_screen','integer_volume_in_daily_screen','absent_from_11_day_receipt') if k in c})
if __name__=='__main__':
    a=argparse.ArgumentParser()
    a.add_argument('mode',choices=MODES)
    a.add_argument('--record',action='store_true',help='store immutable gap evidence only, never a data release')
    z=a.parse_args()
    materialize(z.mode,z.record)
