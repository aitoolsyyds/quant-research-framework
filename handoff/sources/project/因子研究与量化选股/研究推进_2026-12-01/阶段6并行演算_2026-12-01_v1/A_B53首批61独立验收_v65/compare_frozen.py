"""Compare only frozen B53 results and approved fixed-202012 overlap evidence."""
from collections import Counter, defaultdict
import gzip
from hashlib import sha256
import io
import json
import math
import os
from pathlib import Path
import resource
import sys

from oracle import canonical, pin_set, stamp, MODE

H = Path(__file__).resolve().parent
P = H.parent
BOARD = P.parents[1]
B53 = P/'B_首批61跨日期真实公式试点_v53'
RUN = B53/'computed_pilot_v1'
INDEX = BOARD/'中控/新中控接手_2026-12-01/统一REAL已验八类当前产物索引_v1.json'
EXPECT_PIN = '01970072e2bef5b7eee3d8ab9f4deef82a9fe253324d8eae29ff1e58dd9a91bd'
B53_PIN = '516c1a5077a92daf54de7748e4e3f990ff1b8e3488bd17bcaa26ed1e068c52bd'
INDEX_PIN = '5de014bc68a3a33b9953ff2acfefb9c4757847d92df405914d5342b6538f20fd'
KEY = ('source_id','native_security_id','period_id','component_id')
MIB=2**20
CAPS = dict(control=64*MIB,candidate=4*MIB,fixed_regression=160000,own=8*MIB)
OPENED = set()
ALLOWED = set()
LEDGER = []
COUNTS = Counter()


def audit(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).absolute()
    if not p.is_relative_to(BOARD) or p.is_relative_to(H):
        return
    if p not in ALLOWED or args[2] & (os.O_WRONLY | os.O_CREAT | os.O_RDWR | os.O_TRUNC):
        raise PermissionError('A65_COMPARE_OUTSIDE_INPUTS:'+str(p))


def read(path,expected,role='control'):
    path=Path(path).resolve()
    if path in OPENED or COUNTS[role]+path.stat().st_size>CAPS[role]:
        raise ValueError('INPUT_OPEN_LIMIT:'+str(path))
    st=path.stat()
    ALLOWED.add(path)
    try:
        with path.open('rb') as f:
            body=f.read(st.st_size+1)
    finally:
        ALLOWED.remove(path)
    opened=dict(path=str(path),bytes=len(body),sha256=sha256(body).hexdigest(),role=role,opens=1)
    OPENED.add(path)
    COUNTS[role]+=len(body)
    LEDGER.append(opened)
    if isinstance(expected,dict):
        if any(opened[k]!=expected[k] for k in ['bytes','sha256']):
            raise ValueError('SIZE_SHA_DRIFT:'+str(path))
    elif opened['sha256']!=expected:
        raise ValueError('DOCUMENT_SHA_DRIFT:'+str(path))
    after=path.stat()
    if (st.st_ino,st.st_size,st.st_mtime_ns)!=(after.st_ino,after.st_size,after.st_mtime_ns):
        raise ValueError('READ_STAT_DRIFT:'+str(path))
    return body


def keyed(r):
    v=r['native_security_id']
    if type(v) is not int:
        raise ValueError('NATIVE_INTEGER_KEY_REQUIRED')
    return tuple(r[k] for k in KEY)


def ts(s):
    return None if s is None else stamp(s)


def numeric_equal(a,b):
    return (a is None and b is None) or (type(a) is float and type(b) is float and
           math.isfinite(a) and math.isfinite(b) and abs(a-b)<=1e-12+1e-10*abs(b))


def projections(row):
    direct = row['dependency_locators']
    direct = list(direct.values()) if isinstance(direct,dict) else direct
    expansion=row['physical_month_dependencies']
    if not isinstance(direct,list) or any(type(loc) is not str for loc in direct):
        raise ValueError('INVALID_DIRECT_LOCATOR_SCHEMA')
    if not isinstance(expansion,dict) or not set(expansion)<=set(direct):
        raise ValueError('INVALID_MONTH_PHYSICAL_LOCATOR_SCHEMA')
    grouped={loc:pin_set(leaves) for loc,leaves in expansion.items()}
    leaves=set(direct)-expansion.keys()
    for part in expansion.values():
        if any(type(loc) is not str for loc in part):
            raise ValueError('INVALID_LEAF_LOCATOR')
        leaves.update(part)
    return pin_set(direct),pin_set(leaves),grouped


def compare_row(want,actual):
    ffields=['source_version','project_version','parameters','raw_kind','unit_basis','security_id',
             'observation_endpoint','actual_published_at','actual_available_at']
    checks={name:actual.get(name)==want[name] for name in ffields}
    checks['raw_value']=numeric_equal(actual['raw_value'],want['raw_value'])
    checks['status']=actual['state']==want['state']
    checks['raw_status_contract']=actual['state'] in {'FINITE','SOURCE_NULL','HELD'} and (actual['state']=='FINITE')==(type(actual['raw_value']) is float)
    checks['signal_clock']=ts(actual['signal_available_at'])==ts(want['signal_available_at'])
    checks['latest_clock']=ts(actual['latest_input_available_at'])==ts(want['latest_input_available_at'])
    checks['clock_order']=not actual['latest_input_available_at'] or ts(actual['latest_input_available_at'])<=ts(actual['signal_available_at'])
    checks['actual_publication_unknown']=all(actual.get(k) is None for k in ('actual_published_at','actual_available_at','actual_published_available_at','actual_historical_publication_at','actual_historical_available_at'))
    checks['provenance']=actual['origin']==actual['factor_input_origin']=='REAL' and actual['assumed_model_id']==MODE and actual['score'] is None and actual.get('test_only') is not True
    # A derived month locator is never used as a substitute for a physical quote.
    d,l,m=projections(actual)
    checks['direct_locators']=want['direct_locator_set']==d
    checks['leaf_locators']=want['leaf_locator_set']==l
    checks['month_leaf_association']=want['month_leaf_sets']==m
    if 'reference_vintage' in actual:
        checks['role_and_clock_metadata']=actual.get('FF3_is_boolean_only') is True and actual.get('RF_role')=='JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609' and (
            ts(actual['research_use_not_before'])==ts(want['details']['research_use_not_before']))
        checks['reference_selected_rows']=actual['selected_rows']==want['details']['selected']
        checks['reference_zero_month_counts']=actual['zero_count_by_month']==want['details']['zero_month_counts']
    else:
        checks['role_and_clock_metadata']=actual.get('input_role_units')==want['input_fields']
    failed=[f for f,match in checks.items() if not match]
    value=actual['raw_value']
    expected=want['raw_value']
    errors=abs(value-expected) if isinstance(value,float) and isinstance(expected,float) else None
    result=dict(key=keyed(actual),matched=not failed,failed=failed,state_expected=want['state'],
                state_actual=actual['state'],abs_error=errors,checks=len(checks),
                expected_leaf_count=want['leaf_locator_set']['count'],actual_leaf_count=l['count'])
    if failed:
        fields={f:(want.get(f),actual.get(f)) for f in failed if f in ffields+['raw_value']}
        fields.update(clock=(want['latest_input_available_at'],actual['latest_input_available_at']),
                      direct=(want['direct_locator_set'],d),leaves=(want['leaf_locator_set'],l),
                      expected_reason=want['reason'],actual_reason=actual.get('reason',actual.get('known_null_reason')),
                      expected_details=want['details'])
        if 'month_leaf_association' in failed:
            fields['different_derived_groups']=[key for key in sorted(want['month_leaf_sets'].keys()|m.keys())
                                                  if want['month_leaf_sets'].get(key)!=m.get(key)]
        result['diagnostic']=fields
    return result,checks


def json_lines(body):
    with gzip.GzipFile(fileobj=io.BytesIO(body),mode='rb') as f:
        for line in f:
            yield json.loads(line)


def save(path,value):
    data=canonical(value)+b'\n'
    total=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    if total+len(data)>16*MIB:
        raise ValueError('A65_OUTPUT_LIMIT')
    with path.open('xb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def old_hex(r):
    if r is None:
        return None
    if type(r) is not dict or set(r)!={'$d47','value'} or r['$d47']!='float64_hex':
        raise ValueError('EXPECTED_EXACT_D47_FLOAT64_TAG')
    v=float.fromhex(r['value'])
    if not math.isfinite(v):
        raise ValueError('EXPECTED_FINITE_D47_RAW')
    return v


def old_overlap(oldspec, current, expected):
    out=[]
    for family, count in [('MONTH56',179),('REFERENCE5',15)]:
        box=oldspec[family]
        assert box['rows']==count and len(box['parts'])==1
        commit=Path(box['commit']['path'])
        receipt=Path(box['acceptance']['path'])
        approval=json.loads(read(receipt,box['acceptance']['sha256']))
        staged=json.loads(read(commit,box['commit']))
        part=box['parts'][0]
        path=Path(part['path'])
        if family=='MONTH56':
            assert path.parent==P/'A_MONTH56真实输出说明更正_v53'
        else:
            assert path==P/'D_统一REAL分批运行_v47/runs/real_8family_fixed202012_v1/parts/REFERENCE5_00000.jsonl.gz'
        assert approval.get('status') and staged
        seen=set()
        for old in json_lines(read(path,part,'fixed_regression')):
            k=keyed(old)
            if k in seen or k[0] not in box['sources'] or k[2]!='202012':
                raise ValueError('UNEXPECTED_OLD_FAMILY_KEY')
            seen.add(k)
            if k not in current:
                continue
            new=current[k]
            ref=expected[k]
            if family=='MONTH56':
                role_check=(old.get('input_role_units')==ref['input_fields']==new.get('input_role_units'))
                role_evidence='EXPLICIT_OLD_AND_NEW_ROLE_UNITS'
            else:
                # Both adopted source versions use the named FF3-only/RF monthly
                # proxy profile. A generic unit label cannot establish same output unit.
                role_check=(new.get('reference_vintage')=='FF3_FIXED202609_RETROSPECTIVE_MONTHLY_RF_PERCENT_DIV100_DIV21'
                           and new.get('FF3_is_boolean_only') is True
                           and new.get('RF_role')=='JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609'
                           and old.get('project_version')==ref['project_version'])
                role_evidence='ADOPTED_NAMED_FF3_RF_PROJECT_PLUS_NEW_EXPLICIT_ROLE'
            scope=dict(source_version=old['source_version']==new['source_version']==ref['source_version'],
              project_version=old['project_version']==new['project_version']==ref['project_version'],
              parameters=old['parameters']==new['parameters']==ref['parameters'],
              score_clock=ts(old['signal_available_at'])==ts(new['signal_available_at']),
              output_unit=old['unit_basis']==new['unit_basis']==ref['unit_basis'],
              component_and_type=old['raw_kind']==new['raw_kind']==ref['raw_kind']=='float64',
              input_role_units=role_check)
            prior_value=old_hex(old['raw_value'])
            current_value=new['raw_value']
            comparable=all(scope.values())
            out.append(dict(key=k,family=family,comparable=comparable,scope=scope,role_evidence=role_evidence,
                valuation_comparison='MATCH' if comparable and numeric_equal(prior_value,current_value) and old['state']==new['state'] else
                   'VALUE_OR_STATE_DIFFERENCE' if comparable else 'NOT_COMPARABLE',
                same_bits=(prior_value.hex()==current_value.hex()) if isinstance(prior_value,float) and isinstance(current_value,float) else None,
                old_state=old['state'], new_state=new['state'], old_raw=prior_value, new_raw=current_value,
                old_unit=old['unit_basis'],current_unit=new['unit_basis'],
                old_latest=old['latest_input_available_at'],new_latest=new['latest_input_available_at']))
        assert len(seen)==count
    return out


def main():
    sys.addaudithook(audit)
    marker=json.loads(read(H/'EXPECTED_READY.json',EXPECT_PIN,'own'))
    assert marker['status']=='A65_EXPECTATIONS_FROZEN_BEFORE_B53_BODY_OPEN' and marker['keys']==987
    members={Path(x['path']).name:x for x in marker['files']}
    expect_body=read(H/'expected_rows.jsonl.gz',members['expected_rows.jsonl.gz'],'own')
    independent={keyed(x):x for x in json_lines(expect_body)}
    assert len(independent)==987
    manifest=json.loads(read(B53/'delivery_manifest.json',B53_PIN))
    bmembers={r['relative_path']:r for r in manifest['files']}
    ready=json.loads(read(B53/'DELIVERY_READY.json',bmembers['DELIVERY_READY.json']))
    native=json.loads(read(B53/'native_exit_receipt.json',bmembers['native_exit_receipt.json']))
    run=json.loads(read(RUN/'result_manifest.json',bmembers['computed_pilot_v1/result_manifest.json']))
    assert ready['expected_and_actual_keys']==native['expected_and_actual_keys']==run['actual_keys']==987
    assert ready['pid']==native['pid']==run['pid']==82603 and native['session']==67708 and native['actual_exit']==0
    assert native['actual_formula_calls']==run['formula_calls']==1 and run['raw_price_bucket_opens']==0 and run['labels']==run['effects']==0
    assert len(run['parts'])==4
    # Later historical comparison uses only the actual columns required for cross-version comparability.
    current={}
    all_keys=set(); results=[]; metrics=Counter(); misses=Counter(); state_count=Counter(); partitions=[]
    for part in run['parts']:
        n=part['path'];period=part['batch']
        assert n==period+'.jsonl.gz' and period in {'201001','201801','202012','202512'}
        commit='computed_pilot_v1/'+period+'.commit.json'
        assert json.loads(read(B53/commit,bmembers[commit]))==part
        rel='computed_pilot_v1/'+n
        assert bmembers[rel]['bytes']==part['compressed_bytes'] and bmembers[rel]['sha256']==part['compressed_sha256']
        raw=read(B53/rel,bmembers[rel],'candidate')
        digest=sha256()
        nbytes=0; keys=[]; count=Counter()
        with gzip.GzipFile(fileobj=io.BytesIO(raw),mode='rb') as fh:
            for line in fh:
                nbytes+=len(line)
                if nbytes>part['plain_bytes']:
                    raise ValueError('B53_DECLARED_PLAIN_CAP')
                digest.update(line);row=json.loads(line);key=keyed(row)
                if key in all_keys or key[2]!=period or key not in independent:
                    raise ValueError('B53_EXACT_KEYSET_DRIFT')
                all_keys.add(key);keys.append(key)
                state_count[row['state']]+=1;count[row['state']]+=1
                answer,checks=compare_row(independent[key],row)
                results.append(answer)
                if key[2]=='202012':
                    current[key]={k:row.get(k) for k in ('source_version','project_version','parameters','signal_available_at',
                        'unit_basis','raw_kind','input_role_units','reference_vintage','FF3_is_boolean_only','RF_role','state','raw_value','latest_input_available_at')}
                for test,match in checks.items():
                    metrics[test]+=1
                    if not match:
                        misses[test]+=1
        assert count==part['statuses'] and len(keys)==part['row_count'] and nbytes==part['plain_bytes']
        assert digest.hexdigest()==part['plain_sha256'] and sha256(canonical(keys)).hexdigest()==part['complete_keys_sha256']
        partitions.append(dict(period=period,compressed_bytes=len(raw),plain_bytes=nbytes,keys=len(keys),
                               state_counts=count,independent_failures=sum(not r['matched'] for r in results if r['key'][2]==period)))
    assert all_keys==set(independent) and state_count==run['overall']
    # Persist the new comparison before opening either old factor file.
    save(H/'first61_comparison_rows.json',results)
    save(H/'candidate_comparison_summary.json',dict(keys=len(results),match_rows=sum(x['matched'] for x in results),
          mismatched_rows=sum(not x['matched'] for x in results),metrics=metrics,mismatches=misses,
          states=state_count,parts=partitions,old_body_used_as_oracle=False))
    print(json.dumps(dict(stage='A65_B53_COMPARE_DONE',pid=os.getpid(),matches=sum(x['matched'] for x in results),
                     mismatches=misses)),flush=True)
    old_index=json.loads(read(INDEX,INDEX_PIN))
    assert old_index['status']=='CURRENT_ACCEPTED_EIGHT_FAMILY_CORRECTED_RESULT_PINS'
    overlap=old_overlap(old_index['families'],current,independent)
    counts=Counter((x['family'],x['valuation_comparison']) for x in overlap)
    save(H/'fixed202012_overlap.json',dict(keys=len(overlap),comparison_counts=[dict(family=f,status=s,keys=n)
         for (f,s),n in sorted(counts.items())],rows=overlap,prior_output_used_only_after_new_comparison=True))
    memory=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    assert memory<=1024*MIB
    save(H/'comparison_read_ledger.json',dict(pid=os.getpid(),role_bytes=COUNTS,read_events=LEDGER,
        candidate_data_opens=4, fixed202012_data_opens=2, price_source_opens=0, labels=0, effects=0,
        peak_rss_bytes=memory,producer_formula_reexecutions=0))
    print(json.dumps(dict(stage='A65_COMPARISONS_PERSISTED',pid=os.getpid(),overlap=len(overlap),
          unmatched=sum(not x['matched'] for x in results),rss=memory)),flush=True)
    return 0 if not misses else 2


if __name__=='__main__':
    try:
        sys.exit(main())
    except Exception:
        p=H/'comparison_failure_ledger.json'
        if not p.exists():
            save(p, dict(stage='FAILED',pid=os.getpid(),bytes_by_role=COUNTS,read_events=LEDGER))
        raise
