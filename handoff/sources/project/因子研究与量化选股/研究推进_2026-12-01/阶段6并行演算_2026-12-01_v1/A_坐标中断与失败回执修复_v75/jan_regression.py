"""Post-authorization January overlap comparator. Never calls a formula."""
import argparse
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path

from thinrunner import H, COMMIT_VERSION, VERIFIER_SHA, LAUNCHER_SHA, decoded_microbatch, comparison_projection, future_release, rows_key, save
from prepare_bucket import A69, A71, CAP, P, Inputs, canonical, need, sha, stat

A70=P/'A_月度61真实校准_v70'
SHA_A70='fbe5f51feb5e3ef27d2eaf78e91d497133f82e55ff13aed55cad307f8c0bcd95'


class FileDigest:
    def __init__(self,raw):
        self.raw=raw
        self.count=0
        self.hash=sha256()

    def read(self,n=-1):
        b=self.raw.read(n)
        self.count+=len(b)
        self.hash.update(b)
        return b


def fields_digest(row):
    return {k:sha(canonical(v)) for k,v in comparison_projection(row).items()}


def old_jan(rx):
    m=rx.json(A70/'delivery_manifest.json',SHA_A70)
    part=next(x for x in m['part_commits'] if x['kind']=='resume' and x['year']=='2010')
    expected=part['payload']
    path=A69/'real_calibration_v70/shards/2010/features.jsonl.gz'
    before=stat(path)
    need(str(path)==expected['path'] and before[2]==expected['bytes'],'A70_EXACT_COMMITTED_JAN_INPUT')
    out={}
    plain=sha256()
    with path.open('rb',buffering=0) as f:
        measured=FileDigest(f)
        with gzip.GzipFile(fileobj=measured,mode='rb') as g:
            for line in g:
                plain.update(line)
                x=json.loads(line)
                k=rows_key(x)
                need(k not in out and k[0]=='201001' and x['origin']=='REAL','A70_EXACT_JAN_SCOPE')
                out[k]=dict(core=fields_digest(x),context=x.get('prepared_context_hash'),
                    input_fingerprint=x.get('typed_supply_manifest_hash'),scope=x['scope_profile'])
    need(stat(path)==before and measured.count==expected['bytes'] and measured.hash.hexdigest()==expected['sha256']
         and plain.hexdigest()==part['plain_sha256'] and len(out)==3111,'A70_ACTUAL_EXACT_OLD_PART')
    return out,dict(opens=1,bytes=measured.count,sha256=expected['sha256'],path=str(path))


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--release',type=Path,required=True)
    ap.add_argument('--run-dir',type=Path,required=True)
    args=ap.parse_args()
    target=args.run_dir.resolve()
    need(target.parent==H and target.name.startswith('run_') and target.is_dir(),'OWNED_REAL_RUN_ROOT')
    rx=Inputs()
    release=future_release(rx,args.release)
    need(release.get('frozen_A70_Jan_overlap_regression_released') is True,
         'REAL_JAN_COMPARISON_NOT_YET_RELEASED')
    codec=rx.import_member('codec',A71,'codec.py')
    geo=json.loads(rx.member(A71,'pilot_v1/format_contract.json'))
    parts=list(sorted((target/'committed').glob('H1_*/commit.json')))
    need(len(parts)==11,'ALL_C79_H1_COMMITS_REQUIRED')
    found={}
    run_ids=set()
    for path in parts:
        m=json.loads(path.read_bytes())
        need(m['result_origin']=='REAL' and m['complete_wire_match'] is True and
             m['commit_schema_version']==COMMIT_VERSION and m['commit_verifier_sha256']==VERIFIER_SHA and
             m['checkpoint_launcher_sha256']==LAUNCHER_SHA,
             'ACTUAL_A75_FIRST_YEAR_H1_REQUIRED')
        run_ids.add(m['identity'])
        for x in decoded_microbatch(codec,path.parent,m,geo):
            k=rows_key(x)
            if k[0]!='201001':
                continue
            need(k not in found,'REPEATED_C79_JAN_KEY')
            found[k]=dict(core=fields_digest(x),scope=x['scope_profile'],
               context=x.get('prepared_context_hash'),input_fingerprint=x.get('typed_supply_manifest_hash'))
    need(len(run_ids)==1 and len(found)==3111,'C79_EXACT_JAN_OUTPUT')
    expected,read=old_jan(rx)
    changed=Counter()
    mismatches=[]
    need(set(found)==set(expected),'EXACT_JAN_OVERLAP_KEYS')
    for k,row in found.items():
        old=expected[k]
        new=row['core']
        if canonical(old['core'])!=canonical(new):
            mismatches.append(dict(key=k,fields=sorted(a for a in new.keys()|old['core'].keys() if
                                a not in new or a not in old['core'] or canonical(new[a])!=canonical(old['core'][a]))))
        changed['scope']+=row['scope']!=old['scope']
        changed['whole_context']+=row['context']!=old['context']
        changed['input_fingerprint']+=row['input_fingerprint']!=old['input_fingerprint']
    save(target/'A70_Jan_overlap_comparison.json',dict(keys=3111,mismatches=mismatches,
        known_scope_or_context_differences=changed,original_pin=read,run_identity=next(iter(run_ids)),
        rawbits_status_units_clocks_and_full_leaf_equal=not mismatches,formula_calls=0))
    raise SystemExit(2 if mismatches else 0)


if __name__=='__main__':
    main()
