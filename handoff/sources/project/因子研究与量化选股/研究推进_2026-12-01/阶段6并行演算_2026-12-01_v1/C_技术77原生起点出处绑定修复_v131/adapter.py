"""In-memory boundary for a separately authorized B64/C83 native-first probe."""
from copy import deepcopy
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
import re

PROFILE='PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE'
STC_PROFILE='PRICE_STC_RATIONAL_UNITY_256_NATIVE_START_NO_RESET_V1_CANDIDATE'
STC='TALIB::STC'
CLOCK_PROFILE='PRICE265_DAILY_NEXT_XNAS_CLOSE_PLUS_ONE_CONDITIONAL_V1'
ARCHIVE_START='1997-12-31'
REAL_BOUND='REAL_VERIFIED_TYPED_ARCHIVE_BOUNDARY'
ART_BOUND='ARTIFICIAL_VERIFIED_SNAPSHOT_BOUNDARY'
UNKNOWN='UNPROVED_LEFT_PREFIX'
FIELDS=('open','high','low','close','closeadj','closeunadj','volume')


def need(ok,label):
    if not ok:
        raise ValueError(label)


def instant(v):
    actual=datetime.fromisoformat(v)
    need(actual.utcoffset() is not None,'AWARE_MODEL_CLOCK')
    return actual


@dataclass(frozen=True)
class Boundary:
    origin: str
    native_id: int
    namespace: int
    coverage_start: str
    coverage_end: str
    status: str
    reference: str
    checkpoint_sha256: str | None
    checkpoint_manifest_sha256: str | None
    qualification_scope_sha256: str | None


def boundary_anchor(api,boundary,calendar,rows,provenance):
    """Earliest observed slot is chosen before inspecting quality or values."""
    need(type(boundary) is Boundary and api.origin==provenance.get('origin')==boundary.origin
         and type(boundary.native_id) is int and boundary.native_id>0 and boundary.namespace==1,
         'BOUNDARY_ORIGIN_NATIVE_NAMESPACE')
    real=boundary.origin=='REAL'
    need(boundary.origin in ('REAL','ARTIFICIAL_NATIVE_SHAPE') and
         boundary.status in ({REAL_BOUND,UNKNOWN} if real else {ART_BOUND,UNKNOWN}),
         'EXPLICIT_BOUNDARY_PROFILE')
    if real:
        need(boundary.coverage_start==ARCHIVE_START and boundary.reference.startswith('C127_OWNED_CHECKPOINT:')
             and all(isinstance(h,str) and re.fullmatch('[0-9a-f]{64}',h) for h in
                 (boundary.checkpoint_sha256,boundary.checkpoint_manifest_sha256,boundary.qualification_scope_sha256)),
             'B57_CHECKPOINT_AND_SCOPE_PINS_REQUIRED')
    else:
        need(boundary.reference.startswith('ARTIFICIAL:') and
             boundary.checkpoint_sha256 is boundary.checkpoint_manifest_sha256 is boundary.qualification_scope_sha256 is None,
             'FICTITIOUS_DATA_MUST_REMAIN_ARTIFICIAL')
    ds=[r['date'] for r in calendar]
    need(ds and ds==sorted(set(ds)) and all(date.fromisoformat(day).isoformat()==day for day in ds)
         and (ds[0],ds[-1])==(boundary.coverage_start,boundary.coverage_end)
         and all(instant(x['close_at'])<instant(x['ready_at']) for x in calendar)
         and all(instant(left['ready_at'])==instant(right['close_at']) for left,right in zip(calendar,calendar[1:])),
         
         'DECLARED_CONTIGUOUS_PROJECT_CALENDAR')
    days=set(ds)
    need(all(type(k) is date and str(k) in days for k in rows),'OBSERVED_DATE_WIRE')
    return min(rows).isoformat() if rows else None


def prefix_view(bound,anchor,decision):
    """Expose no future anchor. A known first row is never skipped to improve quality."""
    if bound.status==UNKNOWN:
        return None,'HELD','UNKNOWN_EARLIER_NATIVE_PREFIX'
    if anchor is None or anchor>decision:
        return None,'SOURCE_NULL','NO_NATIVE_OBSERVATION_BY_ENDPOINT'
    return anchor,None,None


def run(api,boundary,calendar,observed,opens,provenance,appointments,sources,*,stc_profile=None):
    """Only the frozen recursive evaluator computes numerical values. Caller supplies verified inputs."""
    anchor=boundary_anchor(api,boundary,calendar,observed,provenance)
    native=boundary.native_id
    security=f'SHARADAR:{native}'
    need(stc_profile in (None,STC_PROFILE) and len(sources)==len(set(sources))==77
         and set(sources)==set(api.engine.seeds),'FROZEN_77_STC_SCOPE')
    prepared=api.prepare(native,calendar,observed,opens,provenance=provenance)
    need(prepared.context.ids==[security] or tuple(prepared.context.ids)==(security,),'EXACT_PREPARED_NATIVE')
    raw=[]
    for a in appointments:
        day=a['observation_session']
        need(day in prepared.index and a['quote_ready_at']==a['qualification_asof_at']==calendar[prepared.index[day]]['ready_at']
             and instant(a['score_at'])==instant(a['quote_ready_at'])+timedelta(seconds=1),'ADOPTED_CLOCK')
        raw.append(dict(period_id=day,observation_endpoint=day,signal_at=a['score_at'],output_ids=[security]))
    scope=api.engine.bind(prepared,raw,sources)
    ctx=prepared.context
    expect={(d['period_id'],src,component) for d in raw for src in sources
            for component in api.engine.catalog[src]['components']}
    leaves={}
    for (_,i),r in ctx.rows.items():
        for field in r['fields'].values():
            loc=field['locator']
            day=calendar[i]['date']
            need(leaves.setdefault(loc,day)==day,'ONE_DATED_LOCATOR')
    out={}
    engine=api.engine
    boundary_doc=asdict(boundary)
    boundary_sha=api.mod.digest(boundary_doc)
    scope_sha=api.mod.digest(dict(boundary_sha256=boundary_sha,keys=sorted(expect),schedule=raw,
                                  source_hashes=scope['source_hashes'],clock_profile=CLOCK_PROFILE))
    if stc_profile:
        rec=engine.rec['records'][STC]
        need(rec['kind']=='STC_CERTIFIED' and rec['accepted_route']['parameters']=={'fast':23,'slow':50,'cycle':10},
             'EXACT_FROZEN_STC_CERTIFIED_ROUTE')
    with api.mod.LOCK, engine.public.session(), engine.recursive.isolated():
        try:
            for q in scope['schedules']:
                day=q['period_id']
                active,state,reason=prefix_view(boundary,anchor,day)
                for sid in sources:
                    ctx.reset(security,q)
                    rec=engine.rec['records'][sid]
                    chosen=STC_PROFILE if sid==STC else PROFILE
                    if sid==STC and stc_profile is None:
                        status,why='HELD','STC_NATIVE_START_PROFILE_NOT_SELECTED'
                    else:
                        status,why=state,reason
                    if status is not None:
                        records=[dict(component_id=c,raw=None,status=status,reason_codes=[why],
                                      dependency_locators=[],latest_input_available_at=None,
                                      seed_identity=None,certificate=None)
                                 for c in rec['outputs']]
                    else:
                        seed=prepared.index[active]
                        records=engine.recursive.evaluate(rec,ctx,seed,engine.runtime)
                    for record in records:
                        r=engine._normalize(record,ctx,sid,prepared)
                        key=(day,sid,r['component_id'])
                        need(key in expect and key not in out and r['origin']==api.origin
                             and r['security_id']==security,'EXACT_ORIGIN_NATIVE_AND_COMPONENT')
                        need(all(loc in leaves and leaves[loc]<=day for loc in r['dependency_locators'])
                             and (r['latest_input_available_at'] is None or
                                  instant(r['latest_input_available_at'])<=instant(q['signal_at'])),
                             'CAUSAL_DEPENDENCY_TIME_AND_IDENTITY')
                        identity=r.get('seed_identity')
                        if status is None:
                            need(isinstance(identity,dict) and r.get('seed_identity_sha256')==api.mod.digest(identity)
                                 and identity['seed_date']==active and identity['seed_index']==prepared.index[active]
                                 and identity['security_id']==security and identity['source_id']==sid
                                 and r['prefix_bars']==q['index']-prepared.index[active]+1,
                                 'EARLIEST_PREFIX_IDENTITY_WITHOUT_RESET')
                        else:
                            need(identity is None and r['raw'] is None,'SUPPRESSED_OUTPUT_CANNOT_HAVE_SEED_OR_VALUE')
                        certificate=r.get('certificate')
                        if sid==STC and r['status']=='FINITE':
                            need(stc_profile==STC_PROFILE and isinstance(certificate,dict)
                                 and certificate.get('certificate_status')=='CERTIFIED_RATIONAL_TARGET'
                                 and certificate.get('enclosure',{}).get('scale_power2')==256
                                 and certificate.get('export_certificate',{}).get('raw')==r['raw'],
                                 'FINITE_STC_EXACT_256BIT_CERT_REQUIRED')
                        certificate_binding=None if certificate is None else api.mod.digest(dict(
                            certificate=certificate,source_seed_identity_sha256=r.get('seed_identity_sha256'),
                            candidate_scope_sha256=scope_sha,key=key,signal_at=q['signal_at']))
                        r.update(certificate=deepcopy(certificate),certificate_binding_sha256=certificate_binding,
                                 candidate_boundary=boundary_doc.copy(),candidate_boundary_sha256=boundary_sha,
                                 candidate_scope_sha256=scope_sha,production_profile=PROFILE,
                                 recursive_profile=chosen if sid!=STC or stc_profile else None,
                                 earlier_history_scope='PRE_SNAPSHOT_HISTORY_NOT_VERIFIED',
                                 observation_anchor=active,seed_boundary_is_ipo=False,
                                 native_security_id=native,source_namespace_id=1,input_frequency='daily',
                                 score_frequency='daily_observation',output_schedule_profile=CLOCK_PROFILE,
                                 quote_endpoint_assumed_available_at=calendar[q['index']]['ready_at'],
                                 qualification_asof_at=calendar[q['index']]['ready_at'],
                                 history_boundary_ref=boundary.reference,snapshot_coverage_start=boundary.coverage_start,
                                 actual_available_at=None,actual_published_at=None)
                        out[key]=r
        finally:
            engine.runtime.ht_cache.clear()
            engine.runtime.cert_cache.clear()
    need(set(out)==expect,'EXACT_107_COMPONENT_GRID')
    return [out[k] for k in sorted(out)]
