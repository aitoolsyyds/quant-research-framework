"""Artificial producer rows to exercise positive, negative and blind comparator cases."""
from copy import deepcopy
from datetime import datetime
import json
import os
from zoneinfo import ZoneInfo

import pyarrow as pa
import compare as c

checks=[]


def check(label,cond):
    assert cond,label
    checks.append(label)


def fixture():
    sid='SHARADAR:777999'
    rp='2020-07-31'
    ord0=21
    filed='2020-09-01'
    modeled='2020-09-02T20:00:00+00:00'
    sig='2020-12-01T21:00:00+00:00'
    at='2020-12-01T20:00:00+00:00'
    key=('JKP153:cash_at','202011',sid,'raw_exact')
    role='currency ratio'
    orc=dict(value='1/2',refs=[dict(report_period=rp,field='assets',source_ordinals=[ord0])])
    expected=dict(key=list(key),source_version='V_SRC',project_version='V_PROJ',parameters={'x':3},
        output_unit=role,score_at=sig,value_kind='rational_exact',allowed_states=['FINITE'],unique_state='FINITE',
        oracle=orc,effective_fields=['assets'],additional_preparation_fields=[])
    p=dict(raw_rg=3,raw_offset=9,source_ordinal=ord0,key_part='part_3',key_source='keys.parquet',
        key_sha256='f'*64,key_rg=0,key_row_in_rg=0,key_row_in_file=0)
    l=dict(requested_native_id=sid,decoded_native_id=sid,filing_day=filed,model_clock=modeled,
        dimension='ARY',reportperiod=rp,source_locator=p,snapshot_currency='USD',native_row_eligible_for_snapshot_context=True)
    q={ord0:{'assets':0,'domain__assets':0}}
    report=dict(first_clock=modeled,latest_filing=filed,visible=[ord0],latest_ordinals=[ord0],
        cells={'assets':dict(ord=[ord0],clock=modeled,state='VALID',notice_refs=[])})
    case={'_reports':{('ARY',rp):report},'visible_mismatch_ordinals':[]}
    key_locator={c.ORD:ord0,'part_id':p['key_part'],'key_source_path':p['key_source'],'key_source_sha256':p['key_sha256'],
        'key_rg':p['key_rg'],'key_row_in_rg':p['key_row_in_rg'],'key_row_in_file':p['key_row_in_file']}
    ver={c.ORD:ord0,'raw_source_row_group':3,'raw_source_row_offset':9,'decoded_native_id':sid,
        'issuer_currency_basis':dict(application_identity=sid,currency_basis=c.UNIT,historical_currency_claim=False,
            historical_entity_claim=False),'filing_day':filed,'reporting_currency_snapshot':'USD',
        'vintage_binding_state':'BOUND_CANDIDATE_CLOCKED','modeled_version_clock':modeled,
        'parse':0,'domain':0,'source_key_locator':key_locator,'revision_state':'AR'}
    loc='D59:REPORT:'+sid+':ARY:'+rp
    field=dict(dimension='ARY',reportperiod=rp,field='assets',native_assumed_available_at=modeled,
        model_anchor_next_session_close=None,source_ref=dict(namespace='D59_NATIVE_FIELD',input_origin='ARTIFICIAL',
            locator=loc,selected_filing_day=filed,cell_state='VALID',used_versions=[ver],notice_locators=[]))
    member=dict(dimension='ARY',reportperiod=rp,field=None,requested_field='ROW_MEMBERSHIP_ONLY',
        native_assumed_available_at=modeled,model_anchor_next_session_close=at,
        source_ref=dict(namespace='D59_NATIVE_REPORT_CATALOG',input_origin='ARTIFICIAL',locator=loc,
        version_ordinals=[ord0],clock_bound=True))
    row=dict(zip(c.ID_FIELDS,key),source_version='V_SRC',project_version='V_PROJ',parameters={'x':3},
        context_version=c.VERSION,unit_basis=role,signal_available_at=sig,origin='ARTIFICIAL',
        raw_kind='rational_exact',raw_numerator='1',raw_denominator='2',raw_value='1/2',raw_exact='1/2',
        state='FINITE',reason='VALUE',latest_input_available_at=at,actual_published_at=None,
        actual_available_at=None,historical_currency_or_entity_proven=False,used=[member,field])
    ms=c.model_lookup([dict(session_date='2020-12-01',close=at)])
    return row,expected,case,{ord0:l},q,ms


def independent_controls():
    base,w,case,last,q,model=fixture()
    def analyze(edit=None,modified=None,ep=None):
        row=deepcopy(base)
        if edit:
            edit(row)
        found=c.Notes()
        found.observe(row,ep or w,modified or case,last,q,model,origin='ARTIFICIAL')
        return found
    a=analyze()
    check('synthetic matching row and arithmetic evidence pass',not a.issues and a.cover['predeclared_exact_fraction']==1
          and a.cover['full_physical_and_key_locator']==1)
    def version(x):return x['used'][1]['source_ref']['used_versions'][0]
    def field(x):return x['used'][1]['source_ref']
    edits=[
        ('wrong key',lambda r:r.update(period_id='202012'),'exact_key'),
        ('project version',lambda r:r.update(project_version='BAD'),'source_project_versions'),
        ('registered context',lambda r:r.update(context_version='OLD'),'pinned_context_version'),
        ('old unit',lambda r:r.update(unit_basis='BASE_CURRENCY_UNVERIFIED'),'output_unit'),
        ('altered parameter',lambda r:r['parameters'].update(x=5),'parameters'),
        ('signal early',lambda r:r.update(signal_available_at='2020-12-01T19:00:00+00:00'),'request_clock_exact'),
        ('invented actual public clock',lambda r:r.update(actual_published_at='2020-07-31T21:00:00Z'),
          'native_origin_and_actual_unknown'),
        ('float-like wire number',lambda r:r.update(raw_value=0.5),'wire_rational_exact_consistency'),
        ('valid rational but wrong formula number',lambda r:r.update(raw_value='2/3',raw_exact='2/3',
                                                                    raw_numerator='2',raw_denominator='3'),'predeclared_exact_fraction'),
        ('uncanonical scaled fraction',lambda r:r.update(raw_exact='2/4'),'wire_rational_exact_consistency'),
        ('future native dependency',lambda r:r['used'][1].update(native_assumed_available_at='2020-12-03T21:00:00Z'),
          'source_leaf_no_future'),
        ('wrong independently reconstructed author model clock',lambda r:r['used'][0].update(
          model_anchor_next_session_close='2020-11-30T21:00:00+00:00'),'independent_membership_month_end_model_clock'),
        ('source native substitution',lambda r:version(r).update(decoded_native_id='SHARADAR:666'),
          'source_native_and_version_attribution'),
        ('mixed origin leaf',lambda r:field(r).update(input_origin='REAL'),'leaf_input_origin'),
        ('bad ordinal',lambda r:version(r).update(parquet_physical_ordinal=999),'exact_independent_chosen_field_vintage'),
        ('bad physical offset',lambda r:version(r).update(raw_source_row_offset=10),'full_physical_and_key_locator'),
        ('parse quality',lambda r:version(r).update(parse=5),'quality_parse_and_domain_original_exact'),
        ('notice silently dismissed',lambda r:field(r).update(notice_locators=['D55:NOTICE:1']),'exact_scope_only_notice_dependencies'),
        ('history certification fabricated',lambda r:version(r)['issuer_currency_basis'].update(historical_currency_claim=True),
         'snapshot_report_currency_and_entity_boundary'),
        ('missing literal dependencies',lambda r:r.update(used=[]),'predeclared_arithmetic_inputs_represented'),
    ]
    for name,edit,issue in edits:
        check('caught '+name,analyze(edit).issues[issue]==1)
    broad=dict(w,unique_state=None,oracle=None,allowed_states=['FINITE','SOURCE_NULL','HELD'])
    d=analyze(lambda r:version(r).update(parse=7),ep=broad)
    check('allowed-set does not pass a bad field identity or quality leaf',d.issues['quality_parse_and_domain_original_exact']==1)
    orig=deepcopy(base);orig.update(period_id='201801',security_id='SHARADAR:114116',
        state='HELD',reason='NATIVE_REPORT_IDENTITY_OR_CONTEXT_NOT_PROVED',raw_exact=None,raw_value=None,
        raw_numerator=None,raw_denominator=None,used=[],native_held_candidate_ordinals=[19],
        latest_input_available_at=None)
    target=dict(w,key=[orig['source_id'],'201801','SHARADAR:114116',orig['component_id']],
        unique_state='HELD',allowed_states=['HELD'],oracle=None)
    n=c.Notes()
    refused={'_reports':{},'visible_mismatch_ordinals':[19]}
    n.observe(orig,target,refused,last,q,model,origin='ARTIFICIAL')
    check('identity-held row no cross-native leaves',not n.issues)
    n=c.Notes()
    n.observe(dict(orig,state='SOURCE_NULL'),target,refused,last,q,model,origin='ARTIFICIAL')
    check('identity-held cannot be silently changed to source NULL',n.issues['all_identity_held_without_numeric_leaves']==1)
    try:
        c.unique([base,base],lambda r:tuple(r[x] for x in c.ID_FIELDS))
    except ValueError as e:
        check('duplicate complete key rejected',str(e)=='DUPLICATE_INDEX_KEY')
    else:
        raise AssertionError('duplicate artificial key passed')


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    independent_controls()
    io=c.Inputs()
    header,b60=c.header_bind(io)
    e,case,lineage,q,model=c.expectation_indices(io,header,b60)
    check('frozen B60+ B61 read and eight MiB expanded harness limit',
        len(e)==2592 and len(case)==16 and len(lineage)==722 and len(q)==722
        and io.count['expected']+io.expected_decoded<=c.CAP['expected'])
    check('B60 strict results maintain precise independent scope',
        sum(x['unique_state']=='FINITE' for x in e.values())==29 and
        sum(x['unique_state']=='HELD' for x in e.values())==162)
    out=dict(state='PASS_ARTIFICIAL_COMPARATOR_AND_REAL_EXPECTATION_DECODE_ONLY',pid=os.getpid(),checks=checks,
         control_bytes=io.count['control'],expected_encoded_bytes=io.count['expected'],
         expected_decoded_bytes=io.expected_decoded,candidate_bytes=0,prior_result_bytes=0,
         rss_bytes=c.rss(),threads=[pa.cpu_count(),pa.io_thread_count()],
         at=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat())
    with (c.H/'selftest_result.json').open('x') as f:
        json.dump(out,f,ensure_ascii=False,indent=2)
        f.write('\n')
    print(json.dumps({**{k:v for k,v in out.items() if k!='checks'},'check_count':len(checks)},ensure_ascii=False))


if __name__=='__main__':
    main()
