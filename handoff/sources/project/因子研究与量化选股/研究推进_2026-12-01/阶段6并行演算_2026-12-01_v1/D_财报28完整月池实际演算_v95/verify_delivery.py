"""Read only the new D93 producer outputs and frozen control metadata."""
from collections import Counter
from datetime import datetime
from fractions import Fraction
import gzip
import hashlib
import json
import os
from pathlib import Path
import re

OUT=Path(__file__).resolve().parent


def pin(path):
    body=path.read_bytes()
    return dict(path=str(path),bytes=len(body),sha256=hashlib.sha256(body).hexdigest()),body


def read_pin(descriptor):
    actual,body=pin(Path(descriptor['path']))
    assert actual==descriptor, descriptor['path']
    return body


def obj(path):
    return json.loads(path.read_bytes())


def native_key(row):
    return row['security_id'],row['source_id'],row['period_id'],row['component_id']


def digest_keys(keys):
    enc=('\t'.join(key)+'\n' for key in sorted(keys))
    return hashlib.sha256(''.join(enc).encode()).hexdigest()


def validate_ledger(run,scope,release):
    desc,body=pin(run/'read_ledger.jsonl')
    ledger=[json.loads(line) for line in body.splitlines()]
    starts=[r for r in ledger if r['event']=='PREPARED_STARTED']
    returned=[r for r in ledger if r['event']=='PREPARED_RETURNED']
    read_order=('keys','report_context','facts','quality')
    allowed=[scope['reference_snapshot'],
        *(part['files'][role] for part in scope['prepared_reads']['parts'] for role in read_order)]
    assert len(allowed)==len({r['path'] for r in allowed})==len(starts)==len(returned)==709
    assert [{k:r[k] for k in ('path','bytes')} for r in starts]==[
        {k:r[k] for k in ('path','bytes')} for r in allowed]
    assert [{k:r[k] for k in ('path','bytes','sha256')} for r in returned]==allowed
    assert sum(r['bytes'] for r in returned)==release['prepared_bytes']==350760923
    assert ledger[-1]['event']=='D93_COMPLETE' and not any('FAIL' in r['event'] for r in ledger)
    return desc, ledger, returned


def validate_row(row,card,score):
    state=row['state']
    clocks=[datetime.fromisoformat(ref[k]) for ref in row['used']
            for k in ('native_assumed_available_at','model_anchor_next_session_close') if ref.get(k)]
    clock=datetime.fromisoformat(row['latest_input_available_at']) if row['latest_input_available_at'] else None
    assert clock==max(clocks,default=None), native_key(row)
    assert row['origin']=='REAL' and row['raw_kind']=='rational_exact'
    assert row['source_version']==card['source_version'] and row['project_version']==card['project_version']
    assert row['unit_basis']==card['output_unit'] and row['parameters']==card['source_parameters']
    assert datetime.fromisoformat(row['signal_available_at'])==score
    assert row['actual_published_at'] is row['actual_available_at'] is None
    assert row['historical_currency_or_entity_proven'] is False
    assert all(r.get('dimension') in ('ARY',None) for r in row['used'])
    if state=='FINITE':
        value=Fraction(row['raw_exact'])
        assert str(value)==row['raw_value']==row['raw_exact']
        assert str(value.numerator)==row['raw_numerator'] and str(value.denominator)==row['raw_denominator']
        assert clock is not None and clock<=score
    else:
        assert state in ('SOURCE_NULL','HELD','REJECTED') and row['reason']
        assert all(row[n] is None for n in ('raw_value','raw_exact','raw_numerator','raw_denominator'))
    return state


def main():
    launch=obj(OUT/'launch_receipt.json')
    run=Path(launch['native_output_dir'])
    producer_exit=int((OUT/'native_exit.txt').read_text())
    assert producer_exit==0
    release=json.loads(read_pin(launch['producer_start']['release']))
    scope=json.loads(read_pin(release['D92_execution_plan']))
    cards={r['source_id']:r for r in scope['operator_cards']}
    targets=set(scope['targets'])
    score=datetime.fromisoformat(scope['decision_at'])
    assert len(cards)==28 and set(cards)==set(scope['sources']) and len(targets)==2590
    expected={(n,s,scope['period'],'raw_exact') for n in targets for s in cards}
    assert len(expected)==72520
    ledger_pin, ledger, returned=validate_ledger(run,scope,release)
    premath_pin,body=pin(run/'premath.json')
    provider=json.loads(body)
    assert provider['prepared_read_count']==709 and provider['counts']['parts']==177
    assert provider['counts']['physical_prepared_rows']==874071 and provider['financial_catalog_completed'] is False
    result_pin,body=pin(run/'result.json')
    result=json.loads(body)
    assert result['keys']==72520 and result['prepared_objects']==709 and result['prepared_bytes']==350760923
    assert result['original_source_reads']==result['labels_effects']==0
    assert result['independent_arithmetic_QA_done'] is False
    states=Counter()
    by_source={sid:Counter() for sid in cards}
    reasons=Counter()
    checked=set()
    links={ledger_pin['path']:ledger_pin,premath_pin['path']:premath_pin,result_pin['path']:result_pin}
    commits=result['bucket_commits']
    assert len(commits)==64 and [r['commit'] for r in ledger if r['event']=='BUCKET_COMMITTED']==commits
    for bucket,cp in enumerate(commits):
        c=json.loads(read_pin(cp))
        links[cp['path']]=cp
        assert c['bucket']==bucket and c['status']=='D93_ATOMIC_VALID_BUCKET' and c['origin']=='REAL'
        pp=c['payload']
        rows=map(json.loads,gzip.decompress(read_pin(pp)).splitlines())
        links[pp['path']]=pp
        bucket_keys=set()
        local=Counter()
        for row in rows:
            key=native_key(row)
            assert key in expected and key not in checked and int(key[0].split(':')[-1])%64==bucket
            state=validate_row(row,cards[key[1]],score)
            checked.add(key)
            bucket_keys.add(key)
            local[state]+=1
            by_source[key[1]][state]+=1
            reasons[state,row['reason']]+=1
        assert len(bucket_keys)==c['keys'] and digest_keys(bucket_keys)==c['expected_keys_sha256']
        assert dict(local)==c['states']
        states.update(local)
    assert checked==expected and digest_keys(checked)==result['key_digest'] and dict(states)==result['states']
    assert all(sum(x.values())==2590 for x in by_source.values())
    log=(OUT/'run.log').read_text()
    rss=int(re.search(r'(\d+)\s+maximum resident set size',log)[1])
    output_bytes=sum(p.stat().st_size for p in run.iterdir() if p.is_file())
    assert sorted(str(p) for p in run.iterdir() if p.is_file())==sorted(links)
    assert 0<rss<=release['caps']['rss_bytes'] and output_bytes<=release['caps']['output_bytes']
    proof=dict(status='D95_PRODUCER_OUTPUT_AND_LEDGER_READBACK_PASS',producer_pid=launch['pid'],
        verification_pid=os.getpid(),native_producer_exit=producer_exit,
        keys=len(checked),sources=len(cards),securities=len(targets),key_sha256=result['key_digest'],
        states=dict(states),per_source={s:dict(by_source[s]) for s in sorted(by_source)},
        reasons=[dict(state=s,reason=r,keys=n) for (s,r),n in reasons.most_common()],
        prepared_objects=len(returned),prepared_bytes=result['prepared_bytes'],
        selected_records=provider['counts']['selected'],producer_peak_rss_bytes=rss,
        producer_elapsed_seconds=result['elapsed_seconds'],output_bytes=output_bytes,buckets=len(commits),
        verified_original_prepared_body_reopens=0,readback_of_independent_expected_values=0,
        original_source_reads=0,labels_effects=0,independent_arithmetic_QA_done=False,
        recoverability=dict(committed_bucket_payloads='sealed independently per bucket',
            premath='metadata only, no persisted in-memory index to resume after process exit'))
    with (OUT/'readback.json').open('x') as f:json.dump(proof,f,ensure_ascii=False,indent=2)
    with (OUT/'linked_outputs.json').open('x') as f:json.dump(links,f,ensure_ascii=False,indent=2)
    print('D95_READBACK',proof['verification_pid'],len(checked),dict(states),rss,output_bytes,flush=True)


if __name__=='__main__':
    main()
