"""Fresh artificial independent expectations for the C77 wire and runner."""
from copy import deepcopy
from fractions import Fraction
import gzip
import json
import math
import os
from pathlib import Path
import resource
import time

from compare import (MODE,QUAL,SCOPE,SUFFIX,Coordinates,Index,Node,atom_code,atom_identity,check_expected,
                     compare_row,decode_fraction,digest,fbits,key,leaf_comparison,lines,numeric_equal,
                     projections,row_fingerprint,wire)
from run_compare import scan

H=Path(__file__).resolve().parent
CHECKS=[]
SCORE='2020-02-03T21:00:01+00:00'
AT='2020-02-03T21:00:00+00:00'
PHYS1='A61_REAL:P:1:2:3:9:4:5:100:closeunadj'
PHYS2='A61_REAL:P:2:1:3:9:7:2:102:closeadj'
ABSENT='A61_REAL:ABSENT:7:2020-01-07:closeadj'
DERIVED='A61_REAL_STOCKS:SHARADAR:7:2020-01:closeadj_return'
PUBLIC='A61_REAL:RF:manual-public.csv:8'
POS='OSAP:2026.10:Price'
SOURCE={'source_file_id':'SYNTHETIC_ORIGINAL','source_snapshot_id':'SYNTHETIC_SNAPSHOT'}
RUN='C77_SYNTHETIC_V1'


def good(name, value):
    assert value,name
    CHECKS.append(name)


def rejects(name, fn, error):
    try:fn()
    except (KeyError,AssertionError,ValueError) as e:assert error in str(e),(name,repr(e))
    else:raise AssertionError(name)
    CHECKS.append(name)


def set_node(index, leaves):
    a=sorted(x for x in set(leaves) if type(x)is int)
    b=sorted(x for x in set(leaves) if type(x)is str)
    names=[]
    for leaf in a:
        ns,ordinal,field=atom_identity(leaf)
        names.append(f'Q:{ns}:{ordinal}:{field}')
    short=digest(wire(sorted(names+b)))
    h,node=Node.parse([short,a,b],index)
    return h,node,dict(sha256=h,count=len(a)+len(b))


def fixture():
    idx=Index({(1,9):Coordinates(2,3,4,5,100,7,'2020-01-31',AT),
               (2,9):Coordinates(1,3,7,2,102,7,'2020-01-08','2020-01-09T21:00:00+00:00')})
    a,b=atom_code(1,9,'closeunadj'),atom_code(2,9,'closeadj')
    l='ABSENT:7:2020-01-07:closeadj'
    h,root,root_ref=set_node(idx,[a,DERIVED,PUBLIC])
    j,child,child_ref=set_node(idx,[b,l])
    meta=dict(source_version={'source':'synthetic-v1'},project_version='SYNTHETIC_USE',parameters={'timeperiod':1},
              raw_kind='float64',unit_basis='USD',observation_endpoint='2020-01-31')
    r=dict(meta,period_id='202001',native_security_id=7,source_id=POS,component_id='raw',security_id='SHARADAR:7',
           raw_value=0.25,raw=0.25,state='FINITE',score=None,signal_available_at=SCORE,latest_input_available_at=AT,
           qualification_model_clock=SCORE,origin='REAL',factor_input_origin='REAL',scope_profile=SCOPE,
           assumed_model_id=MODE,qualification_model_id=QUAL,actual_published_at=None,actual_available_at=None,
           typed_supply_manifest_hash=RUN,physical_locator_convention=SUFFIX,**SOURCE,
           input_role_units={'stocks.closeunadj':'USD'},dependency_locators=[PHYS1,DERIVED,PHYS1,PUBLIC],
           physical_month_dependencies={DERIVED:[PHYS2,ABSENT,PHYS2]})
    e=dict(meta,key=['202001',7,POS,'raw'],origin='REAL',raw_value=0.25,raw_float64_bits=fbits(.25),
           raw_exact='1/4',state='FINITE',signal_available_at=SCORE,qualification_model_at=SCORE,
           latest_input_available_at=AT,input_fields={'stocks.closeunadj':'USD'},
           direct_node=root_ref,month_nodes={DERIVED:child_ref})
    return idx,{h:root,j:child},r,e


def changed(r,**fields):
    a=deepcopy(r)
    a.update(fields)
    return a


def commit(rows):
    b=b''.join(wire(r)+b'\n' for r in rows)
    states={}
    for r in rows:states[r['state']]=states.get(r['state'],0)+1
    return gzip.compress(b,mtime=0),dict(keys=len(rows),states=states,plain_sha256=digest(b),
        key_sha256=digest(wire(sorted(key(x) for x in rows))))


def main():
    start=time.monotonic()
    idx,nodes,r,e=fixture()
    check_expected(e)
    good('all_fields_types_clocks_roles_and_leaves',compare_row(r,e,idx,nodes,SOURCE,RUN)[0]==[])
    good('same_carrier_ordinal_in_two_namespaces',atom_code(1,9,'closeadj')!=atom_code(2,9,'closeadj'))
    good('group_association_and_full_root_set',all(leaf_comparison(r,e,idx,nodes)[0].values()))
    rejects('altered_original_ordinal',lambda: projections(changed(r,dependency_locators=[
        PHYS1.replace(':100:',':101:'),DERIVED,PUBLIC]),idx),'PHYSICAL_LOCATOR_FULL_COORDINATE')
    rejects('altered_carrier_offset',lambda: projections(changed(r,dependency_locators=[
        PHYS1.replace(':2:3:9',':2:4:9'),DERIVED,PUBLIC]),idx),'PHYSICAL_LOCATOR_FULL_COORDINATE')
    rejects('altered_native',lambda: projections(changed(r,native_security_id=8,security_id='SHARADAR:8'),idx),
        'PHYSICAL_LOCATOR_FULL_COORDINATE')
    rejects('false_absent_leaf',lambda: projections(changed(r,dependency_locators=[
        'A61_REAL:ABSENT:7:2020-01-31:closeunadj',DERIVED,PUBLIC]),idx),'ABSENT_LOCATOR_OBSERVED_OR_FUTURE')
    rejects('month_group_without_direct_root',lambda:projections(changed(r,dependency_locators=[PHYS1,PUBLIC]),idx),
        'DERIVED_MONTH_WITHOUT_ROOT')
    rejects('future_quote_leaf',lambda:projections(changed(r,observation_endpoint='2020-01-30'),idx),'PHYSICAL_LOCATOR_TIME')
    rejects('quote_leaf_one_second_future',lambda:projections(changed(r,signal_available_at='2020-02-03T20:59:59+00:00'),idx),
        'PHYSICAL_LOCATOR_TIME')
    good('missing_member_fails_math_expanded_set',not leaf_comparison(changed(r,
        physical_month_dependencies={DERIVED:[PHYS2]}),e,idx,nodes)[0]['complete_physical_and_reference_leaf_set'])
    reorders=changed(r,dependency_locators=list(reversed(r['dependency_locators'])))
    dedup=changed(r,physical_month_dependencies={DERIVED:[PHYS2,ABSENT]})
    fp=row_fingerprint(r,wire(r)+b'\n')
    for name,x in [('order_changed',reorders),('duplicate_removed',dedup)]:
        good(name+'_set_still_matches',all(leaf_comparison(x,e,idx,nodes)[0].values()))
        good(name+'_ordered_wire_differs',row_fingerprint(x,wire(x)+b'\n')[1]!=fp[1])
    good('full_metadata_changes_detected',row_fingerprint(changed(r,metadata='new'),wire(changed(r,metadata='new'))+b'\n')[0]!=fp[0])
    good('signed_zero_type_bits_retained',fbits(-0.0)!=fbits(0.0) and numeric_equal(-0.0,0.0))
    good('strict_float64_and_numeric_margin',numeric_equal(.25+1e-12,.25) and not numeric_equal(.25+3e-10,.25)
        and not numeric_equal(True,1.) and not numeric_equal(1,1.) and not numeric_equal(None,0.))
    good('explicit_null_state_distinct_from_held','state' in compare_row(changed(r,state='HELD',raw_value=None,raw=None),
        changed(e,state='SOURCE_NULL',raw_value=None,raw_float64_bits=None,raw_exact=None),idx,nodes,SOURCE,RUN)[0])
    good('wrong_formula_version_param_unit','source_version' in compare_row(changed(r,source_version='other'),e,idx,nodes,SOURCE,RUN)[0]
        and 'parameters' in compare_row(changed(r,parameters={}),e,idx,nodes,SOURCE,RUN)[0]
        and 'unit_basis' in compare_row(changed(r,unit_basis='unrelated'),e,idx,nodes,SOURCE,RUN)[0])
    good('exact_plus_one_qualification' ,'completion_clock' in compare_row(changed(r,qualification_model_clock=AT),e,idx,nodes,SOURCE,RUN)[0])
    good('actual_publication_never_inferred','origin_and_unknown_publication' in compare_row(changed(r,actual_published_at=AT),
        e,idx,nodes,SOURCE,RUN)[0])

    large=Fraction((1<<16000)+11,(1<<15000)+29)
    for n,x in enumerate((large,-large,Fraction(0))):
        v={'numerator_hex':hex(x.numerator),'denominator_hex':hex(x.denominator)}
        good(f'exact_rational_hex_{n}',decode_fraction(v)==x and fbits(float(decode_fraction(v)))==fbits(float(x)))
    rejects('invalid_fraction_denominator',lambda:decode_fraction({'numerator_hex':'0x1','denominator_hex':'0x0'}),
        'EXACT_RATIONAL_CANONICAL')
    rejects('noncanonical_fraction',lambda:decode_fraction({'numerator_hex':'0x2','denominator_hex':'0x4'}),
        'EXACT_RATIONAL_CANONICAL')
    ok,meta=commit([r])
    copies=[]
    fps,_=scan(ok,meta,{key(r)},RUN,lambda k,y:copies.append(y))
    good('same_buffer_gzip_canonical_typed_readback',len(fps)==1 and copies==[r])
    duplicate,dc=commit([r,r])
    rejects('duplicate_candidate_key',lambda:scan(duplicate,dc,{key(r)},RUN,lambda k,r:None),
        'UNEXPECTED_DUPLICATE_OR_WRONG_RUN_KEY')
    rejects('missing_candidate_key',lambda:scan(ok,meta,{key(r),('202001',8,POS,'raw')},RUN,lambda k,r:None),
        'COMMITTED_SHARD_KEYS_STATES_OR_SHA')
    rejects('wrong_run_identity',lambda:scan(ok,meta,{key(r)},'bad',lambda k,r:None),
        'UNEXPECTED_DUPLICATE_OR_WRONG_RUN_KEY')
    rejects('manufactured_commit_digest',lambda:scan(ok,dict(meta,plain_sha256='0'*64),{key(r)},RUN,lambda k,r:None),
        'COMMITTED_SHARD_KEYS_STATES_OR_SHA')
    rejects('canonical_read_disallows_ambiguous_json',lambda:list(lines(gzip.compress(b'{"x":1,"x":2}\n'),canonical=True)),
        'DUPLICATE_JSON_PROPERTY')
    rejects('raw_json_tamper_not_normalized_away',lambda:list(lines(gzip.compress(b'{ "x":1 }\n'),canonical=True)),
        'NONCANONICAL_FULL_ROW')
    result=dict(status='C77_ARTIFICIAL_COMPARATOR_PASS',checks=CHECKS,count=len(CHECKS),pid=os.getpid(),
        exit_code=0,elapsed=time.monotonic()-start,rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        candidate_bodies=0,C76_real_value_bodies=0,A68=0,raw_source=0,production_calculations=0,effect=0)
    with (H/'test_result.json').open('x') as f:json.dump(result,f,indent=2);f.write('\n')
    print(f'PASS {len(CHECKS)} pid={os.getpid()}',flush=True)


if __name__=='__main__':
    main()
