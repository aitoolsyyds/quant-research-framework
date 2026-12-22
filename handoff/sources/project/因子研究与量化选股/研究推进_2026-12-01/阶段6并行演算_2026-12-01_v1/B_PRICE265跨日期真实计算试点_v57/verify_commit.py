"""Close the B57 output keys and receipt hashes, with no input-body reads."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import gzip
import json
import math
import os

H=Path(__file__).resolve().parent


def load(file):
    return json.loads(file.read_bytes())


def canonical(obj):
    return json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def digest(data):
    return sha256(data).hexdigest()


def main():
    root=H/'computed_pilot_v1'
    final=load(root/'result_manifest.json')
    started=load(H/'started.json')
    preflight=load(H/'preflight.json')
    joined=load(root/'join_verified.json')
    assert joined['rows']==35128 and joined['formula_calls']==0 and joined['origin']=='REAL'
    assert final['resume_identity']==started['resume_identity']==joined['resume_identity']
    assert digest(canonical(started['identity']))==final['resume_identity']
    caps=preflight['caps']
    assert final['cache_encoded_plus_decoded_bytes']<=caps['cache']
    assert final['open_encoded_plus_decoded_bytes']<=caps['open']
    assert final['rss_bytes']<=caps['rss'] and final['threads']=={'compute':2,'io':2}
    assert all(final['read_counts'][k]<=caps[k] for k in ('control','reference','cache','open'))
    assert Counter(e['category'] for e in final['input_opens'] if e['category']!='control')==dict(cache=1,open=1,reference=3)
    assert all(final[k]==0 for k in ('raw_source_opens','old_result_opens','labels','ic','groups','backtests','effects'))
    expected_parts={(pid,s['period_id']):s for pid,sc in preflight['planned_batches'].items() for s in sc}
    assert len(expected_parts)==16
    assert {(str(p['native_id']),p['period_id']) for p in final['parts']}==set(expected_parts)
    assert len(final['parts'])==len(list(root.glob('*.jsonl.gz')))==len(list(root.glob('*.commit.json')))==16

    unique=set()
    states=Counter()
    reasons=Counter()
    seeds=0
    locators=0
    certificates=0
    earliest_recursive={}
    legacy_permission=Counter()
    by_period={}
    for p in final['parts']:
        target=root/p['path']
        commit=load(root/(target.name.removesuffix('.jsonl.gz')+'.commit.json'))
        assert p==commit and p['resume_identity']==final['resume_identity']
        c=sha256()
        with target.open('rb') as f:
            for b in iter(lambda:f.read(2**20),b''):
                c.update(b)
        assert target.stat().st_size==p['compressed_bytes'] and c.hexdigest()==p['compressed_sha256']
        plain=sha256()
        plain_bytes=0
        keys=[]
        part_states=Counter()
        part_locs=0
        part_certs=0
        seedn=0
        q=expected_parts[(str(p['native_id']),p['period_id'])]
        with gzip.open(target,'rb') as f:
            for line in f:
                plain.update(line)
                plain_bytes+=len(line)
                r=json.loads(line)
                k=tuple(r[name] for name in ('source_id','period_id','security_id','component_id'))
                assert k not in unique and r['security_id']==q['output_ids'][0] and r['native_security_id']==p['native_id']
                assert r['period_id']==p['period_id'] and r['observation_endpoint']==q['observation_endpoint']
                assert r['origin']=='REAL' and r['actual_published_at'] is None and r['actual_available_at'] is None and r['score'] is None
                cue=datetime.fromisoformat(r['signal_available_at'])
                assert cue==datetime.fromisoformat(q['signal_at']) and cue.tzinfo is not None
                avail=r['latest_input_available_at']
                assert avail is None or datetime.fromisoformat(avail)<=cue
                knd=r['scalar_kind']
                assert knd in {'integer','float64'}
                raw=r['raw']
                if r['status']=='FINITE':
                    assert type(raw) is (int if knd=='integer' else float) and math.isfinite(raw)
                else:
                    assert raw is None
                if r['reason_codes']==['BEFORE_REGISTERED_SEED']:
                    assert r['status']=='SOURCE_NULL' and not r['dependency_locators']
                    assert r['observation_endpoint']<r['seed_identity']['seed_date']
                    seedn+=1
                    if r['source_id'] in {'TALIB::RSI','TALIB::STC'}:
                        earliest_recursive.setdefault(r['source_id'],r['seed_identity']['seed_date'])
                reasons.update(set(r['reason_codes']))
                legacy_permission[str(r['REAL_permission']) if 'REAL_permission' in r else 'ABSENT']+=1
                part_states[r['status']]+=1
                part_locs+=len(r['dependency_locators'])
                part_certs+=r.get('certificate') is not None
                unique.add(k)
                keys.append(k)
        assert len(keys)==p['rows']==316 and dict(part_states)==p['states']
        assert part_locs==p['locator_refs'] and part_certs==p['certified_payloads'] and seedn==p['early_registered_seed_null']
        assert digest(canonical(keys))==p['key_sha256'] and plain.hexdigest()==p['plain_sha256'] and plain_bytes==p['plain_bytes']
        states.update(part_states)
        by_period.setdefault(p['period_id'],Counter()).update(part_states)
        seeds+=seedn
        locators+=part_locs
        certificates+=part_certs
    assert len(unique)==final['rows']==5056 and len({k[0] for k in unique})==265
    assert digest(canonical(sorted(unique)))==final['scope_keys_sha256']==preflight['scope_keys_sha256']
    assert dict(states)==final['states'] and seeds==final['preseed_structural_nulls'] and locators==final['dependency_locator_occurrences']
    print(json.dumps(dict(status='PASS_COMMITTED_OUTPUT_STRUCTURE_AND_RESUME_IDENTITY_ONLY',pid=os.getpid(),
             input_body_reopens=0,scope_keys=5056,source_ids=265,parts=16,states=dict(states),
             preseed_nulls=seeds,preseed_specific_seed_examples=earliest_recursive,dependency_locator_occurrences=locators,
             certificates=certificates,status_by_period=by_period,legacy_emitter_REAL_permission=legacy_permission,
             reason_counter=dict(reasons),resume_identity=final['resume_identity']),ensure_ascii=False))


if __name__=='__main__':
    main()
