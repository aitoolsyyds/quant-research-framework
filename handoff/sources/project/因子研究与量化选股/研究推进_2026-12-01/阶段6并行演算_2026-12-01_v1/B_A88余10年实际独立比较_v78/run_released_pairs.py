"""Run five separately authorized B76 comparisons, sequential and once."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
import json
import os
import re
import subprocess
import sys
import time
import traceback

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
INDEX=CTL/'B78后续成功年份准读索引_v1.json'
INDEX_SHA='9ac2ccea39ce890bb745765865998d24cd03384a4ab0b3b3d8f3bfe410f09b98'
B76=N/'B_A87逐年独立比较准备_v76'
COMPARATOR_SHA='d76c116ff81e1f1b5ec369ed721aa7b62ab535c138c44f9c179eaff43add58b1'
B76_SHA='4d09f9ee4b0638c03dd68b281447cba82d11eaf068803cdcdb88f70adc3e9ad4'
B75=N/'B_桶08余13年独立预期_v75'
B75_SHA='8d6aae4c046bfa161748cc2a3bee89df5414070f1169daa6759430a4daaf177b'
PAIRS=((2014,2016),(2017,2018),(2019,2020),(2021,2022),(2023,2024))
CAPS=dict(encoded=32<<20,arrow=256<<20,rss=1024<<20,threads=2)


def need(ok,error):
    if not ok:raise ValueError(error)


def digest(b):return sha256(b).hexdigest()


def pinned(path,hs):
    path=Path(path)
    need(path.is_absolute() and path.resolve()==path,'CANONICAL_PINNED_PATH')
    b=path.read_bytes();need(digest(b)==hs,'CONTROL_SHA:'+str(path));return b


def pin(path):
    b=path.read_bytes();return dict(path=str(path),bytes=len(b),sha256=digest(b))


def write(p,obj):
    b=(json.dumps(obj,sort_keys=True,ensure_ascii=False,indent=2,allow_nan=False)+'\n').encode()
    with p.open('xb') as f:f.write(b)
    return dict(path=str(p),sha256=digest(b),bytes=len(b))


def precheck():
    idx=json.loads(pinned(INDEX,INDEX_SHA))
    need(idx['status']=='EXACT_COMPLETED_SUCCESSFUL_PAIRS_RELEASED_FOR_B76_COMPARE' and idx['max_parallel_comparators']==1
         and idx['original_cache_reads']==0 and idx['new_expected_selection'] is idx['efficacy'] is False and
         tuple(tuple(r['years']) for r in idx['readsets'])==PAIRS,'EXACT_PRODUCER_PAIRS_AUTHORIZATION')
    man=json.loads(pinned(B76/'delivery_manifest.json',B76_SHA))
    q=next(x for x in man['files'] if x['relative_path']=='annual_compare.py')
    need(q['sha256']==COMPARATOR_SHA and len(pinned(B76/'annual_compare.py',COMPARATOR_SHA))==q['bytes'],'FROZEN_ORIGINAL_B76')
    ready=json.loads(pinned(B75/'EXPECTED_READY.json',B75_SHA))
    need(ready['status']=='B75_EXPECTED_READY_BEFORE_PRODUCTION' and ready['independent_samples']==20008,'UNCHANGED_ORACLE_AXIS')
    jobs=[]
    for row in idx['readsets']:
        path=Path(row['path']);need(path.parent==CTL,'ONLY_CONTROLLER_READSETS')
        r=json.loads(pinned(path,row['sha256']))
        need(r['B75_expected_ready_sha256']==B75_SHA and r['efficacy'] is False and
             [q['year'] for q in r['years']]==row['years'],'EXACT_READSET_YEARS')
        tag='_'.join(map(str,row['years']));out=N/f'B_A88后续{tag}实际比较_v78'
        need(not out.exists(),'FRESH_PAIR_RESULT_ROOT:'+tag)
        jobs.append((tag,row,out))
    return jobs,ready['years']


def freeze_pair(out,receipt):
    rows=[]
    for p in sorted(out.iterdir()):
        if p.is_file() and p.name!='delivery_manifest.json':
            q=pin(p);q['relative_path']=str(p.relative_to(out));rows.append(q)
    return write(out/'delivery_manifest.json',dict(status=receipt['status'],years=receipt['years'],members=len(rows),files=rows))


def run_pair(tag,row,out,by_year):
    launch=time.monotonic();native_pid=None;exit_status=None;error=None
    log=H/f'{tag}_native.pending.log'
    argv=['/usr/bin/time','-lp',sys.executable,'-u','-B',str(B76/'annual_compare.py'),'--compare',row['path'],row['sha256'],str(out)]
    print(f'B78 START {tag}',flush=True)
    try:
        with log.open('x',encoding='utf-8',buffering=1) as stream:
            child=subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,encoding='utf-8',errors='replace',
                                   env=dict(os.environ,OMP_NUM_THREADS='2',OPENBLAS_NUM_THREADS='2',POLARS_MAX_THREADS='2'),bufsize=1)
            need(child.stdout is not None,'CAPTURE_PTY_CHILD_OUTPUT')
            with child.stdout as lines:
                for line in lines:
                    stream.write(line)
                    m=re.search(r'Annual B76 comparator PID (\d+)',line)
                    if m:
                        native_pid=int(m[1]);print(f'B78 ACTUAL COMPARATOR {tag} PID={native_pid}',flush=True)
                    if m or line.startswith(('{','real ','A87 ')) or 'Error' in line or 'Traceback' in line:
                        print(line,end='',flush=True)
            exit_status=child.wait()
    except Exception:
        error=traceback.format_exc();print(error,flush=True)
        if 'child' in locals() and child.poll() is None:
            # Finish observing the same child before starting the next pair.
            exit_status=child.wait()
    out.mkdir(exist_ok=True)
    if log.exists():log.rename(out/'native_comparison.log')
    result_file=out/'result.json';r={};validated={};diagnostic=None
    if result_file.is_file():
        try:
            r=json.loads(result_file.read_bytes());events=r['real_output_and_oracle_read_events']
            need(r['readset_sha256']==row['sha256'] and r['pid']==native_pid and len({e['path'] for e in events})==len(events) and
                 all(e['opens']==1 for e in events),'B78_EXACT_RESULT_IDENTITY_AND_ACTUAL_UNIQUE_READS')
            coverage=Counter()
            for e in events:
                path=e['path'];y=next((str(v) for v in row['years'] if f'/run_bucket08_{v}_a87/' in path),None)
                kind=y if y is not None else 'B75_oracle_reference'
                need(y is not None or Path(path).is_relative_to(B75),'B78_METERED_READ_OUTSIDE_SCOPE')
                coverage[kind]+=e['bytes']
            need(r['raw_market_opens']==r['A73_quote_payload_opens']==r['not_released_results_opened']==r['labels_or_effects']==0,
                 'CLOSE_THE_APPROVED_READ_BOUNDARY')
            byte=r['real_output_and_oracle_budget']
            need(byte.get('current_payload',0)<=CAPS['encoded'] and byte.get('arrow',0)<=CAPS['arrow'] and r['peak_rss_bytes']<=CAPS['rss'],
                 'B78_OBSERVED_PREAPPROVED_CAPS')
            for y,summary in r.get('years',{}).items():
                value=out/f'comparison_{y}.json';ref=pin(value);v=json.loads(value.read_bytes());expected=by_year[y]
                need(int(y) in row['years'] and ref['sha256']==summary['result_sha256'] and expected['full_keys']==v['full_keys']==summary['full_keys']
                     and expected['sample_keys']==v['numerical_keys']==summary['sample_keys'] and
                     v['expected_sample_states']==expected['states'],'B78_FROZEN_ANNUAL_REPORT_PIN')
                diffs=v['difference_counts']
                need(diffs==summary['differences'] and diffs==dict(structure=len(v['structural_differences']),
                     sample=len(v['independent_sample_differences'])),'B78_EXACT_DIFF_COUNTS')
                validated[y]=dict(keys=v['full_keys'],samples=v['numerical_keys'],differences=diffs,
                    sample_states=v['actual_sample_states'],max_abs_error=v['maximum_sample_abs_error'],file=ref,
                    ordered_leaves=v['typed_order_wire']['ordered_direct_and_derived_occurrences'],
                    repeated_ordered_leaves=v['typed_order_wire'].get('repeated_leaf_occurrences',0))
        except Exception:
            diagnostic=traceback.format_exc();print(diagnostic,flush=True)
    else:diagnostic='B76 produced no result.json; native log and exit are retained.'
    passed=(exit_status==0 and error is None and diagnostic is None and r.get('status')=='PASS_A87_RELEASED_ANNUAL_RESULTS' and
            {int(k) for k in validated}==set(row['years']) and all(not any(v['differences'].values()) for v in validated.values()))
    report=dict(status='PASS_B78_RELEASED_PAIR' if passed else 'FAIL_B78_PAIR_RETAINED_NO_RETRY',years=row['years'],
        pid=native_pid,native_exit=exit_status,comparison_argv=argv,readset_sha256=row['sha256'],wrapped_wall_seconds=time.monotonic()-launch,
        peak_rss_bytes=r.get('peak_rss_bytes'),actual_read_budget=r.get('real_output_and_oracle_budget'),
        observed_reads_by_scope=dict(coverage) if 'coverage' in locals() else None,
        read_objects=len(r['real_output_and_oracle_read_events']) if 'real_output_and_oracle_read_events' in r else None,
        frozen_comparisons=validated,actual_native_failure=r.get('exception'),wrapper_exception=error,verification_failure=diagnostic,
        actual_market_cache_reads=r.get('A73_quote_payload_opens'),effect_runs=r.get('labels_or_effects'),automatic_retry=False)
    rec=write(out/'native_execution.json',report);m=freeze_pair(out,report)
    print(json.dumps(dict(event='B78_PAIR_FROZEN',status=report['status'],years=row['years'],pid=native_pid,exit=exit_status,
          keys=sum(g['keys'] for g in validated.values()),samples=sum(g['samples'] for g in validated.values()),manifest=m),ensure_ascii=False),flush=True)
    return dict(years=row['years'],status=report['status'],native_exit=exit_status,actual_comparison_pid=native_pid,
                per_year=validated,manifest=m,execution=rec,encoded_read_bytes=report['actual_read_budget'],owned_result_dir=str(out))


def main():
    print(f'B78 sequence wrapper PID={os.getpid()}',flush=True)
    slots,y=precheck();done=[]
    for tag,d,out in slots:
        try:receipt=run_pair(tag,d,out,y)
        except Exception:
            # A failed finalization must not cause another source decode or
            # prevent processing the next independent pair.
            e=traceback.format_exc();print(e,flush=True);out.mkdir(exist_ok=True)
            pin_err=write(out/'wrapper_exception.json',dict(years=d['years'],exception=e,automatic_retry=False))
            receipt=dict(years=d['years'],status='FAIL_B78_PAIR_FINALIZATION_RETAINED',error=pin_err,per_year={})
        done.append(receipt)
        write(H/f'{tag}_terminal.json',receipt)
    good=[v for v in done if v['status']=='PASS_B78_RELEASED_PAIR'];annual={k:d for v in good for k,d in v['per_year'].items()}
    result=dict(status='PASS_B78_ALL_FIVE_PAIRS' if len(good)==len(slots) else 'B78_COMPLETE_WITH_FROZEN_PAIR_FAILURES',
        pid=os.getpid(),readset_index_sha256=INDEX_SHA,unchanged_B75_READY_sha256=B75_SHA,
        successful_pairs=len(good),pairs=done,full_keys=sum(x['keys'] for x in annual.values()),
        independent_samples=sum(x['samples'] for x in annual.values()),max_parallel_comparators=1)
    result.update(excluded_years=[2013],labels_or_efficacy=0,raw_or_A73_cache_added_reads=0)
    write(H/'sequence_result.json',result)
    print(json.dumps({k:result[k] for k in ('status','successful_pairs','full_keys','independent_samples')},ensure_ascii=False),flush=True)
    return 0 if len(good)==len(slots) else 1


if __name__=='__main__':raise SystemExit(main())
