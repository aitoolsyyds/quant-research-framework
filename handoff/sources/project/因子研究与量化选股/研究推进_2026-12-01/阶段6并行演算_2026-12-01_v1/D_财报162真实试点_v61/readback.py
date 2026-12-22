"""D61 owned-output correctness and integrity readback. No prepared payload reads."""
from collections import Counter,defaultdict
from datetime import datetime,timezone
from fractions import Fraction
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import shutil

H=Path(__file__).resolve().parent
B=H.parent
D60=B/'D_财报原生版本证据修复_v60'
D58=B/'D_财报162真实供给候选_v58'
R=D60/'real_pilot_v1'
ORD='parquet_physical_ordinal'
M60='9d2ff29b653065de1d8c09c3df61c13d3ae9b62b55dabe78a908ea7c60e2aa66'
C58='d5abeb061ef0df67a8e4788d691bfaf67432bb11f492340b54bc5bdd0b891104'
AUTH='a6e401adf994e8c59b9faf04a5f459c905a5f14fee8bbbb7cc7417954eeaf22b'
READS=[]

def sha(b):
    return hashlib.sha256(b).hexdigest()

def raw(path):
    data=path.read_bytes()
    READS.append(dict(path=str(path),bytes=len(data),sha256=sha(data)))
    return data

def get(path,expected=None):
    data=raw(path)
    assert expected is None or sha(data)==expected,path
    return json.loads(data)

def date(text):
    x=datetime.fromisoformat(text)
    assert x.tzinfo is not None
    return x

def add_group(groups,key,row,line):
    group=groups.setdefault(key,dict(h=hashlib.sha256(),rows=0,states=Counter(),bytes=0))
    group['h'].update(line)
    group['rows']+=1
    group['bytes']+=len(line)
    group['states'][row['state']]+=1

def finish_groups(groups):
    return {key:{k:(v.hexdigest() if k=='h' else v) for k,v in group.items()}
            for key,group in groups.items()}

def parse_gzip(path,visit):
    data=raw(path)
    info=dict(path=str(path),compressed_bytes=len(data),compressed_sha256=sha(data))
    digest=hashlib.sha256()
    length=0
    count=0
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
        for line in stream:
            assert line.endswith(b'\n')
            digest.update(line)
            length+=len(line)
            count+=1
            visit(json.loads(line),line)
    info.update(rows=count,plain_bytes=length,plain_sha256=digest.hexdigest())
    return info

def main():
    pre=get(H/'preflight.json')
    start=get(R/'started.json')
    actual=get(R/'result.json')
    assert start['pid']==4482 and start['receipt_sha']==AUTH
    assert actual['origin']=='REAL' and actual['keys']==2592 and actual['contexts']==16
    assert actual['candidate_diagnostic_pairs']==722 and actual['source_input_bytes']==1403273
    assert actual['source_outside_prepared_reads']==actual['labels_effects']==0
    assert actual['local_input_bytes']<=32<<20 and actual['local_input_bytes']-actual['source_input_bytes']<=24<<20
    assert actual['rss']<=1<<30
    manifest=get(D60/'delivery_manifest.json',M60)
    fixed={x['path']:x for x in manifest['files']}
    for e in pre['active_pins']:
        assert fixed[e['path']]==e and sha(raw(Path(e['path'])))==e['sha256']
    assert raw(H/'native_terminal.log').strip()==b'D61_NATIVE_TERMINAL pid=4482 exit=0'
    contract=get(D58/'proposed_real_call_contract.json',C58)
    expected=set(map(tuple,contract['expected_keys']))
    grid={(row['period_id'],sid):date(row['primary_decision_at']) for row in contract['anchors']
          for sid in row['security_ids']}
    sources={s['source_id']:s for s in contract['sources']}
    keys=set()
    states=Counter()
    reasons=Counter()
    identities=Counter()
    by_period={}
    by_case={}
    fields=Counter()
    row_versions=Counter()
    version_refs=0
    notice_refs=Counter()
    holds=0
    def visit(x,line):
        nonlocal holds,version_refs
        k=(x['source_id'],x['period_id'],x['security_id'],x['component_id'])
        assert k in expected and k not in keys
        keys.add(k)
        spec=sources[x['source_id']]
        assert (x['source_version'],x['project_version'],x['unit_basis'],x['parameters'])==(
                spec['source_version'],spec['project_version'],spec['output_unit'],spec['parameters'])
        assert x['context_version']=='D60_FISCAL162_NATIVE_VERSION_CONTEXT_V1'
        assert x['origin']=='REAL' and x['state'] in ('FINITE','SOURCE_NULL','HELD')
        assert x['actual_published_at'] is None and x['actual_available_at'] is None
        assert x['historical_currency_or_entity_proven'] is False and 'score' not in x
        sig=date(x['signal_available_at'])
        assert sig==grid[x['period_id'],x['security_id']]
        assert x['raw_kind']=='rational_exact'
        if x['state']=='FINITE':
            n=int(x['raw_numerator'])
            d=int(x['raw_denominator'])
            assert d>0
            exact=Fraction(n,d)
            assert exact==Fraction(x['raw_exact']) and str(exact)==x['raw_exact']==x['raw_value']
            assert (n,d)==(exact.numerator,exact.denominator)
            assert x['latest_input_available_at'] is not None and date(x['latest_input_available_at'])<=sig
        else:
            assert all(x[k] is None for k in ('raw_value','raw_exact','raw_numerator','raw_denominator'))
        for ref in x['used']:
            src=ref['source_ref']
            assert src.get('input_origin')=='REAL',src
            if ref.get('field') is not None:
                fields[ref['field']]+=1
            for note in src.get('notice_locators',()):
                notice_refs[note]+=1
            for v in src.get('used_versions',()):
                assert type(v['parquet_physical_ordinal']) is int and v['parquet_physical_ordinal']>=0
                assert v['decoded_native_id'] in (None,x['security_id'])
                assert v['issuer_currency_basis']['historical_currency_claim'] is False
                assert v['issuer_currency_basis']['historical_entity_claim'] is False
                assert 'parse' in v and 'domain' in v and v['source_key_locator']
                version_refs+=1
                row_versions[v['parquet_physical_ordinal']]+=1
        if x['period_id']=='201801' and x['security_id']=='SHARADAR:114116':
            assert x['state']=='HELD' and x['reason']=='NATIVE_REPORT_IDENTITY_OR_CONTEXT_NOT_PROVED'
            assert x['native_held_candidate_ordinals']
            holds+=1
        states[x['state']]+=1
        reasons[x['reason']]+=1
        add_group(by_period,x['period_id'],x,line)
        add_group(by_case,x['period_id']+':'+x['security_id'],x,line)
    result=parse_gzip(R/'pilot_rows.ndjson.gz',visit)
    assert keys==expected and len(keys)==result['rows']==2592 and holds==162
    assert len(by_period)==4 and len(by_case)==16 and all(g['rows']==162 for g in by_case.values())
    diagnostic_ordinals=set()
    def mismatch(x,line):
        ids=[c['requested_native_id'] for c in x['candidate_native_states'] if c['requested_native_id']!=x['decoded_native_id']]
        assert ids and type(x[ORD]) is int and x[ORD]>=0 and x[ORD] not in diagnostic_ordinals
        diagnostic_ordinals.add(x[ORD])
        for k in ids:
            identities[k+' -> '+x['decoded_native_id']]+=1
    diagnostic=parse_gzip(R/'unbound_native_diagnostics.ndjson.gz',mismatch)
    assert diagnostic['rows']==len(diagnostic_ordinals)==113
    assert not diagnostic_ordinals.intersection(row_versions)
    size=sum(p.stat().st_size for p in R.iterdir() if p.is_file())
    assert size<16<<20 and shutil.disk_usage(R).free>=8<<30
    receipt=dict(status='PASS_LOCAL_D61_KEY_TYPE_CLOCK_AND_OUTPUT_INTEGRITY_PENDING_INDEPENDENT_ARITHMETIC',
       pid=os.getpid(),producer_pid=start['pid'],run_state=actual,output_bytes=size,
       gzip_shards=[result,diagnostic],logical_period_shards=finish_groups(by_period),
       logical_security_period_shards=finish_groups(by_case),exact_keys=len(keys),native_scope_held_keys=holds,
       total_state_counts=states,reason_counts=reasons,diagnostic_mismatches=identities,
       distinct_used_physical_ordinals=len(row_versions),direct_version_ref_count=version_refs,
       field_ref_counts=fields,used_notice_locator_counts=notice_refs,
       prepared_inputs_read_again_in_qa=0,old_expected_rows_opened_in_qa=0,actual_financial_source_pages_read=0,
       local_readback_bytes=sum(x['bytes'] for x in READS),readback_inputs=READS,
       readback_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    with (H/'readback_result.json').open('x') as stream:
        json.dump(receipt,stream,ensure_ascii=False,indent=2)
        stream.write('\n')
    print(json.dumps({k:receipt[k] for k in ('status','pid','exact_keys','total_state_counts','output_bytes',
                  'native_scope_held_keys','direct_version_ref_count','local_readback_bytes','gzip_shards')},
                     ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
