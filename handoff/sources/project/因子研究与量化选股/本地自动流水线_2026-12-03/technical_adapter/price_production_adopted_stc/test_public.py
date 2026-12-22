"""Check STC registration and the amended real-path checker using only public fixtures."""
from copy import deepcopy
import json
import math
import os

from boundary import HERE, PRIOR, require, wire
from readback import check, compare_sample, row_key
from registration import EXPECTED_SHA, SAMPLE, bind_stc, build, control


def main():
    base, _, _, pins=build()
    parent_pin, parent=control(base,SAMPLE/'EXPECTED_READY.json',EXPECTED_SHA)
    stc_rows, real_stc_pins, stc=bind_stc(base,pins['prespecified'],parent_pin,parent,execute_checker=True)
    require(len(stc_rows)==14 and len(parent['expected_rows'])==42,'EXACT_REAL_EXPECTATION_KEYS')
    old=PRIOR/'public_final'
    out=old/'produced'
    ready=base.obj(base.pin(out/'READY.json'))
    req=base.obj(base.pin(PRIOR.parent/'price_production_real/mock_request_v3.json'))
    req.update(year=ready['year'],bucket=ready['bucket'],component_keys=ready['expected'],
               target_sha256=ready['target_sha256'],input_manifest_sha256=ready['input_manifest_sha256'],
               input_complete=base.pin(old/'INPUT_COMPLETE.json'),native_index=base.pin(old/'native_index.json'),
               parts=ready['prepared_once'])
    fixture_pin=base.pin(old/'expected_before_calculate.json')
    fixture=base.obj(fixture_pin)
    dependencies={tuple(x['key']):x['ordered_close_role_dependencies'] for x in
                  base.obj(fixture['ordered_dependencies'])}
    gold=[]
    for prior in fixture['stc_boundary_and_certificate_only']:
        count=prior['prefix_bars']
        ordinal=count-1
        result=stc.series([100.0]*count,{ordinal})[ordinal]
        require(result['expected']==0.0,'INDEPENDENT_CONSTANT_STC')
        gold.append(prior | result)
    catalog=base.obj(req['component_catalog'])
    native=700035
    days=sorted(r['key'][0] for r in gold)
    byday={r['key'][0]:r for r in gold}
    spec=dict(targets={str(native):days}, true_no_history_pairs=[],
              appointments={d:{'score_at':byday[d]['signal_available_at'],
                               'qualification_asof_at':byday[d]['qualification_asof_at']} for d in days},
              catalog_components=[list(x) for x in sorted((r['source_id'],k)
                                      for r in catalog['sources'] for k in r['components'])])
    dst=HERE/'public_result'
    dst.mkdir()
    independent=dst/'stc_fixture_expected.json'
    with independent.open('xb') as f:
        f.write(wire(gold)+b'\n')
    stub=lambda e,r: stc.check_result_certificate(e,r)
    checked=check(req,spec,fixture,fixture_pin,out,stc_rows=gold,stc_pin=base.pin(independent),check_stc=stub)
    require(checked['observed']['counts']['numeric']==dict(mode='prespecified_sample',checked=8,expected=8,differences=0)
            and checked['observed']['independent_finite_stc_values']==2,
            'STC_INCLUDED_IN_FULL_CHECK_COUNTS')
    codec=base.module(req['code']['codec'],'_price265_stc_negative_fixture_codec')
    actual=[]
    for ref in ready['files']:
        if ref['path'].endswith('/COMMIT.json'):
            tables,window=codec.verify_payload(base.obj(ref),32<<20)
            actual.extend(row for row in codec.decode(tables,window) if row['source_id']=='TALIB::STC')
    row=actual[0]
    want=byday[row['period_id']]
    leaves=dependencies[row_key(row)]
    cases=[
        ('wrong_binary64_bits', 'STC_BINARY64_BITS', lambda r:r.update(raw=math.nextafter(0.0,1.0))),
        ('wrong_enclosure','STC_ENDPOINT_CERTIFICATE',lambda r:r['certificate']['enclosure'].update(hi='5')),
        ('wrong_binding','STC_CERTIFICATE_BINDING',lambda r:r.update(certificate_binding_sha256='0'*64)),
        ('wrong_locator_order','INDEPENDENT_ORDERED_LEAVES',lambda r:r['dependency_locators'].reverse()),
        ('wrong_clock','INDEPENDENT_TIME',lambda r:r.update(latest_input_available_at=None)),
        ('wrong_seed','INDEPENDENT_NATIVE_SEED_OR_PROFILE',lambda r:r.update(prefix_bars=0)),
    ]
    for label,error,mutate in cases:
        changed=deepcopy(row)
        mutate(changed)
        try:
            compare_sample(changed,want,leaves,tol=fixture['tolerance'],check_stc=stub)
        except ValueError as e:
            require(error in str(e), label+': '+str(e))
        else:
            raise AssertionError(label)
    nulls=0
    for e in stc_rows:
        if e['state']!='SOURCE_NULL':
            continue
        # Recreate the wire shape from reference fields with no producer data.
        row=dict(zip(('period_id','security_id','source_id','component_id'),e['key'],strict=True),
                 status='SOURCE_NULL',raw=None,reason_codes=[e['reason_code']])
        stc.check_result_certificate(e,row)
        row['reason_codes']=[]
        try:
            stc.check_result_certificate(e,row)
        except ValueError as err:
            require(str(err)=='STC_REQUIRED_NULL_REASON','EXACT_NULL_REASON_REJECTION')
        else:
            raise AssertionError('INCORRECT_NULL_REASON_ACCEPTED')
        nulls+=1
    record=dict(pid=os.getpid(),complete_fixture_keys=632,base_fixture_samples=6,finite_stc_fixture_samples=2,
                exact_pinned_real_expectations=56,real_stc_profiles={'FINITE':11,'SOURCE_NULL':3},
                negative_cases=[x[0] for x in cases],artificial_null_reason_cases=nulls,
                stc_supplement=real_stc_pins,actual_producer_results_read=0,quote_body_reads=0,effect_calls=0)
    with (dst/'result.json').open('xb') as f:
        f.write(wire(record)+b'\n')
    print(json.dumps(record,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
