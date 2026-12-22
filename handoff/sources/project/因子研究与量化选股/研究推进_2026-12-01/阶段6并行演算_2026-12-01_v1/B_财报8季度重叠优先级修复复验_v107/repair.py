"""B99 local independent oracle, with ARQ monthly overlap resolved by latest report end."""
import ast
from datetime import date, timedelta
from fractions import Fraction as F
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from types import ModuleType
import warnings

OUT=Path(__file__).resolve().parent
NUM=OUT.parent
OLD=NUM/'B_财报8年季混合事前独立预期_v99'
DIAG=NUM/'B_财报8预期差异独立定位_v105'
OLD_MAN='860d76b615552042303591c0c64b7d6744c65a7c2e12883f754d58e36a8120ee'
DIAG_PIN='472922956a63efc6e20412813952f7a1ce38a9d764fd1710f90546d565a16ac4'
VERSION='B107_B99_ARQ_LATEST_REPORT_DATE_OVERLAP_V1'

def need(ok,reason):
    if not ok:
        raise ValueError(reason)

def pin(p,raw=None):
    raw=p.read_bytes() if raw is None else raw
    return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())

def raw_pin(p,expected):
    buf=p.read_bytes()
    spec=pin(p,buf)
    need(spec==expected if isinstance(expected,dict) else spec['sha256']==expected,'PIN:'+p.name)
    return buf

def dump(p,x):
    with p.open('x',encoding='utf-8') as f:
        json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')

def old_members():
    path=OLD/'delivery_manifest.json'
    raw=raw_pin(path,OLD_MAN)
    return pin(path,raw),{p['path']:p for p in json.loads(raw)['files']}

def compile_patch(mod,raw,name,changes,extra=None):
    text=raw.decode()
    node,=[x for x in ast.parse(raw).body if isinstance(x,ast.FunctionDef) and x.name==name]
    src=ast.get_source_segment(text,node)
    for before,after in changes:
        need(src.count(before)==1,'EXACT_MINIMAL_PATCH_POINT:'+name+':'+before)
        src=src.replace(before,after)
    if extra:
        mod.__dict__.update(extra)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore',SyntaxWarning) # Frozen B99 string warning already logged in B99.
        exec(compile(src,mod.__file__+':B107_LATEST_ARQ_ONLY','exec'),vars(mod))

def patch():
    manifest,members=old_members()
    p=OLD/'mixed_oracle.py'
    raw=raw_pin(p,members[str(p)])
    mod=ModuleType('_b107_exact_frozen_b99')
    mod.__file__=str(p)
    sys.modules[mod.__name__]=mod
    with warnings.catch_warnings():
        warnings.simplefilter('ignore',SyntaxWarning)
        exec(compile(raw,str(p),'exec'),vars(mod))
    baseline=mod.projected
    compile_patch(mod,raw,'projected',[
        ('for (dim,rp),item in reports.items():','for (dim,rp),item in sorted(reports.items()):'),
        ('grid.setdefault(m,{}).setdefault(f,cell)',
         "row=grid.setdefault(m,{})\n"
         "                    if dim=='ARQ':\n"
         "                        row[f]=cell\n"
         "                    else:\n"
         "                        row.setdefault(f,cell)"),
     ])
    compile_patch(mod,raw,'emit',[
        ("file=HERE/'expected_rows.ndjson.gz'","file=OUTPUT/'expected_rows.ndjson.gz'"),
        ("selection=HERE/'sample_selection_lineage.json.gz'","selection=OUTPUT/'sample_selection_lineage.json.gz'"),
        ("for f in HERE.rglob('*')","for f in OUTPUT.rglob('*')"),
        ("P.dump(HERE/'EXPECTED_READY.json'","P.dump(OUTPUT/'EXPECTED_READY.json'"),
        ("code_ready=pin(HERE/'CODE_READY.json')","code_ready=pin(OUTPUT/'CODE_READY.json')"),
        ("state_counts=by_state,by_source=by_source,raw_type=", "expectation_version=REVISION,state_counts=by_state,by_source=by_source,raw_type="),
    ],{'OUTPUT':OUT,'REVISION':VERSION})
    return mod,baseline,manifest,members

def fixture(mod,baseline):
    checks=[]
    def check(name,cond):
        need(cond,'ARTIFICIAL:'+name)
        checks.append(name)
    start=date(2018,1,1)
    days=[start+timedelta(days=i) for i in range(1300)]
    ref=mod.O.Reference(dict(calendar=[(x.isoformat(),x.isoformat()+'T21:00:00+00:00') for x in days],notices=[]))
    sid='SHARADAR:20801'
    target=mod.month(date(2020,12,31))
    score=mod.instant('2021-01-04T21:00:01+00:00')
    q1=date(2020,3,31)
    q2=date(2020,6,30)
    q3=date(2020,9,30)
    def fill(rp,filing,x,ordinal,quality='VALID',dim='ARQ'):
        result={}
        for field in ('assets','revenue'):
            leaf=dict(dimension=dim,field=field,reportperiod=rp.isoformat(),selected_filing_day=filing.isoformat(),
                      state=quality,source_ordinals=[ordinal],
                      native_assumed_available_at=mod.iso(ref.following(filing)),model_anchor_next_session_close=None)
            result[field]=mod.Field(F(x) if x is not None else None,quality,(leaf,))
        return dict(fields=result,membership_clock=ref.following(filing),ordinals=[ordinal])
    base={
        ('ARQ',q2):fill(q2,date(2020,11,12),100,2),
        ('ARQ',q3):fill(q3,date(2020,11,15),140,3),
    }
    def grid(source,f=('assets',)):
        return mod.projected(source,'ARQ',f,target,sid,ref)
    check('staggered_starts_baseline_older_and_revised_newest',baseline(base,'ARQ',['assets'],target,sid,ref)[target]['assets'].value==100
          and grid(base)[target]['assets'].value==140)
    reverse=dict(reversed(tuple(base.items())))
    check('reverse_input_order_same_newest_and_complete_leaf',grid(reverse)[target]['assets']==grid(base)[target]['assets'] and
          grid(reverse)[target]['assets'].leaves[0]['source_ordinals']==[3])
    same=base|{('ARQ',q2):fill(q2,date(2020,12,3),100,2)}
    check('same_start_later_report_wins_despite_earlier_filing',grid(same)[target]['assets'].value==140)
    case={
        ('ARQ',q1):fill(q1,date(2020,8,8),80,1),
        ('ARQ',q2):fill(q2,date(2020,7,12),100,2),
        ('ARQ',q3):fill(q3,date(2020,11,15),140,3),
    }
    turnover=mod.answer('CapTurnover_q',case,('revenue','assets'),target,sid,score,ref)
    check('lag3_overlapping_month_depends_on_newer_quarter',
          turnover['state']=='FINITE' and F(turnover['raw_exact'])==F(7,5) and
          [(r['requested_calendar_lag'],r['source_ordinals']) for r in turnover['used']]==[(0,[3]),(3,[2])])
    held=base|{('ARQ',q3):fill(q3,date(2020,11,15),None,3,'HELD_UNKNOWN')}
    check('latest_report_quality_unknown_blocks_older_good',
          grid(held)[target]['assets'].state=='HELD_UNKNOWN' and
          grid(held)[target]['assets'].leaves[0]['source_ordinals']==[3])
    too_late={('ARQ',q1):fill(q1,date(2020,11,2),500,1),**base}
    check('more_than_six_months_never_carries',
          all(r['assets'].value!=500 for r in grid(too_late).values()))
    ar=fill(date(2019,12,31),date(2020,3,10),250,4,dim='ARY')
    ar_case=base|{('ARY',date(2019,12,31)):ar}
    check('annual_path_unchanged',mod.projected(ar_case,'ARY',['assets'],target,sid,ref)==
          baseline(ar_case,'ARY',['assets'],target,sid,ref))

    # Separate filing revisions are selected before month projection; their
    # order, as-of eligibility, and NULL/held semantics are inherited unchanged.
    def vintage(ordinal,filing,value,code=0):
        f={'assets':value,mod.ORD:ordinal,'source_row_group':0,'source_row_offset':ordinal,
           'revision_state':'AR','history_use_restriction':0}
        q={'assets':code,'domain__assets':0}
        e={'source_key_locator':{'part_id':'ARTIFICIAL'},'decoded_native_id':sid}
        return mod.O.Vintage(f,q,e,filing,ref.following(filing),'USD',mod.BOUND,(('ARQ',q3),),True)
    first=vintage(71,date(2020,11,4),'140')
    good=vintage(72,date(2020,11,20),'160')
    bad=vintage(73,date(2020,12,22),None,5)
    a=mod.select_field([bad,first,good],'assets','ARQ',q3,score,ref,sid)
    b=mod.select_field([bad,good,first],'assets','ARQ',q3,mod.instant('2020-12-01T21:00:01+00:00'),ref,sid)
    check('same_report_period_filing_revision_precedence_unchanged',
          a.state=='REJECTED_QUALITY' and a.leaves[0]['source_ordinals']==[73] and
          b.value==160 and b.leaves[0]['source_ordinals']==[72])
    return checks

def public():
    mod,baseline,m,members=patch()
    checks=fixture(mod,baseline)
    finding=DIAG/'finding.json'
    evidence=json.loads(raw_pin(finding,DIAG_PIN))
    result=dict(status='PUBLIC_REVISION_B107_PASS',tests=checks,pid=os.getpid(),original_709_opens=0,
                paid_checkpoint_opens=0,producer_result_opens=0,B99_binding=m,B105_binding=pin(finding),
                changed_logic=['sorted report end traversal','scope-local ARQ newest report month collision'],
                identical_prior_filing_revision=True,ordinary_annual_projection_unchanged=True)
    dump(OUT/'public_result.json',result)
    dump(OUT/'CODE_READY.json',dict(status='B107_CODE_READY',version=VERSION,script=pin(OUT/'repair.py'),
             B99_manifest=m,public=pin(OUT/'public_result.json'),prior_checkpoint=members[str(OLD/'actual_prepared/INPUT_CHECKPOINT.json')],
             frozen_expected_key_count=144))
    print(f'PUBLIC_PASS pid={os.getpid()} tests={len(checks)}',flush=True)



def emit():
    mod,_,m,members=patch()
    ready=json.loads((OUT/'CODE_READY.json').read_bytes())
    need(ready['status']=='B107_CODE_READY' and ready['version']==VERSION and
         ready['script']==pin(OUT/'repair.py') and ready['B99_manifest']==m
         and ready['public']==pin(OUT/'public_result.json'),'FROZEN_PUBLIC_CHECKS_BEFORE_CHECKPOINT')
    cp=OLD/'actual_prepared/INPUT_CHECKPOINT.json'
    need(ready['prior_checkpoint']==members[str(cp)],'PIN_EXACT_B99_EXISTING_PREPARED_CHECKPOINT')
    raw_pin(cp,ready['prior_checkpoint'])
    mod.emit()
    b=OLD/'expected_rows.ndjson.gz'
    a=OUT/'expected_rows.ndjson.gz'
    old=mod.O.packet_data(members[str(b)])
    revised=mod.O.packet_data(pin(a))
    def key(r):
        return r['security_id'],r['source_id'],r['period_id'],r['component_id']
    k0={key(r):r for r in old}
    k1={key(r):r for r in revised}
    need(len(old)==len(revised)==len(k0)==len(k1)==144 and k0.keys()==k1.keys(),'SAME_144_EXPECTATION_KEYS')
    immutable={'source_id','security_id','period_id','component_id','origin','signal_available_at',
               'actual_available_at','actual_published_at','score','raw_kind','source_version',
               'project_version','unit_basis','parameters'}
    diffs=[]
    changes=Counter()
    for k,r in k0.items():
        n=k1[k]
        need(all(n[f]==r[f] for f in immutable),'SOURCE_UNIT_TIMING_AND_PARAMETER_CONTRACT')
        delta={f for f in r.keys()|n.keys() if r.get(f)!=n.get(f)}
        if not delta:
            continue
        changes.update(delta)
        def leaves(row):
            return [dict(month_lag=x.get('requested_calendar_lag'),dimension=x.get('dimension'),
                         field=x.get('requested_field',x.get('field')),rp=x.get('reportperiod'),
                         ordinals=x.get('source_ordinals'),state=x.get('state')) for x in row['used']]
        diffs.append(dict(key=k,changed_fields=sorted(delta),old_state=r['state'],revised_state=n['state'],
                          old_ordered_leaves=leaves(r),revised_ordered_leaves=leaves(n)))
    expected=DIAG/'finding.json'
    finding=json.loads(raw_pin(expected,DIAG_PIN))
    trace=Path(finding['artifact']['path'])
    witness=json.loads(raw_pin(trace,finding['artifact']))
    assert witness
    raw_changed={tuple(d['key']) for d in diffs if 'raw_exact' in d['changed_fields']}
    witness_keys={(d['key'][1],d['key'][0],d['key'][2],'raw_exact') for d in witness}
    need(witness_keys<=raw_changed,'ALL_EIGHT_LITERAL_REPRODUCTIONS_STILL_PRESENT')
    for x in witness:
        s,n,p,t=x['key']
        k=n,s,p,'raw_exact'
        need(F(k1[k]['raw_exact'])==F(x['newest_datadate_literal_exact']),'MATCH_STANDALONE_B105_LITERAL_FORMULA')
    states=Counter(row['state'] for row in revised)
    dump(OUT/'change_audit.json',dict(status='ACTUAL_144_EXPECTATIONS_REGENERATED_FROM_EXISTING_B99_CHECKPOINT',
          version=VERSION,native_pid=os.getpid(),keys=144,old_state_counts=Counter(row['state'] for row in old),
          new_state_counts=states,keys_with_changed_value=len(raw_changed),keys_with_state_changes=changes['state'],
          keys_with_any_change=len(diffs),changed_fields=changes,expected_original_eight_confirmed=True,
          additional_numeric_changes=sorted(raw_changed-witness_keys),ordered_change_details=diffs,
          B105_independent_witness=finding['artifact'],B99_original_expectation=members[str(b)],
          prepared_payload_reopens=0,original_source_opens=0,producer_result_opens=0,effects=False))
    print(f'B107_COMPARE pid={os.getpid()} keys=144 raw_changed={len(raw_changed)} states_changed={changes["state"]} complete_cases_changed={len(diffs)} chart={dict(states)}',flush=True)

if __name__=='__main__':
    need(len(sys.argv)==2 and sys.argv[1] in ('--public','--emit'),'USAGE')
    globals()[sys.argv[1][2:]]()

