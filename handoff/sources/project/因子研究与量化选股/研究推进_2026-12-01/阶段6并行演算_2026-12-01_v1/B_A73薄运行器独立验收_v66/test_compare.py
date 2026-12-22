"""Only fabricated rows. No imported A73 fixture or B65 value body."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os

from result_compare import Budget,ResultComparison,bits,canonical,compare_january,key


def main():
    rows=[dict(period_id='201001',native_security_id=800008,security_id='SHARADAR:800008',
              source_id='ARTIFICIAL:ExactRaw',component_id='raw',source_version='frozen',project_version='test',
              parameters={},unit_basis='ARTIFICIAL',state=state,raw_kind='float64',raw_value=value,raw=value,
              origin='ARTIFICIAL',factor_input_origin='ARTIFICIAL',typed_supply_manifest_hash='a'*64,
              observation_endpoint='2010-01-29',signal_available_at='2010-02-01T21:00:01+00:00',
              qualification_model_clock='2010-02-01T21:00:01+00:00',latest_input_available_at='2010-02-01T21:00:00+00:00',
              actual_published_at=None,actual_available_at=None,score=None,
              dependency_locators=['Q:first','Q:repeat','Q:first'],physical_month_dependencies={},
              dependency_states=[],scope_profile='first') for state,value in [('FINITE',-0.0),('HELD',None)]]
    rows[1].update(native_security_id=800072,security_id='SHARADAR:800072')
    axes={'201001':dict(observation_endpoint='2010-01-29',score_at='2010-02-01T21:00:01+00:00')}
    contracts={'ARTIFICIAL:ExactRaw':dict(source_version='frozen',project_version='test',parameters={},unit='ARTIFICIAL')}
    keys=[key(r) for r in rows]
    def build(rr):
        c=ResultComparison(keys,axes,contracts,origin='ARTIFICIAL',run_identity='a'*64)
        for r in rr:
            c.add(r)
        return c
    baseline=build(rows)
    assert baseline.recover(build(reversed(rows)))=={}
    alt=deepcopy(rows)
    alt[0].update(raw_value=0.0,raw=0.0,dependency_locators=['Q:first','Q:first','Q:repeat'])
    d=baseline.recover(build(alt))
    assert d[key(rows[0])]==['canonical_row','ordered_leaf_wire','raw_float64_bits']
    assert bits(rows[0]['raw_value'])=='8000000000000000'
    other=deepcopy(rows)
    other[0]['dependency_locators']={'p1':'Q:first','p2':'Q:repeat'}
    third=deepcopy(other)
    third[0]['dependency_locators']={'p2':'Q:repeat','p1':'Q:first'}
    assert build(other).recover(build(third))[key(rows[0])]==['ordered_leaf_wire']
    for case,term in [(rows[:1],'EXACT_FULL_OUTPUT_SET'),([rows[0],rows[0]],'DUPLICATE_OR_OUT_OF_SCOPE_FULL_KEY')]:
        try:build(case).verify_complete()
        except ValueError as ex: assert term in str(ex)
        else: raise AssertionError(term)
    changed=deepcopy(rows)
    changed[1]['scope_profile']='fuller cache'
    a,b=({key(x):x for x in ss} for ss in (rows,changed))
    assert compare_january(a,b,keys)==({}, {'scope_profile':1})
    changed[1]['unit_basis']='wrong'
    assert compare_january(a,b,keys)[0][key(rows[1])]==['unit_basis']
    with TemporaryDirectory(dir=Path(__file__).resolve().parent) as root:
        f=Path(root)/'work.json'
        data=canonical({'artificial':True})
        f.write_bytes(data)
        ledger=Budget([dict(path=str(f),bytes=len(data),sha256=sha256(data).hexdigest(),role='current_payload')],
                      dict(current_payload=len(data),arrow=4))
        assert ledger.get(f,'current_payload')==data
        for fn,term in [(lambda:ledger.get(f,'current_payload'),'REPEATED'),(lambda:ledger.arrow(5),'ARROW')]:
            try:fn()
            except ValueError as ex:assert term in str(ex)
            else:raise AssertionError(term)
    print(json.dumps(dict(status='B66_COMPARATOR_PUBLIC_ARTIFICIAL_PASS',pid=os.getpid(),real_inputs=0,
        checks=10,old_result_inputs=0)),flush=True)


if __name__=='__main__':
    main()
