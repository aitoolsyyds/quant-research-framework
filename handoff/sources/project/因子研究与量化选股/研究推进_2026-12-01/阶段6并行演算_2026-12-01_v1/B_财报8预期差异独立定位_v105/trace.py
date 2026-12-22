"""Rebuild only the eight reported B99 coordinates from its frozen inputs."""
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import date, datetime
from fractions import Fraction as F
from hashlib import sha256
import gzip
import io
import json
import os
from pathlib import Path
import re

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
P=NUM.parents[1]
CTL=P/'中控/新中控接手_2026-12-01'
B99=NUM/'B_财报8年季混合事前独立预期_v99'
D94=NUM/'D_财报8年季混合完整月池准备_v94'
UPSTREAM=P/'数据备份/OSAP_2026.10/公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode/DataDownloads/CompustatQuarterly.py'
SAMPLE_DIFF=CTL/'D98财报8完整月池独立对照中控结果_v1.json'
SAMPLE_DIFF_SHA='cdcafe803143c8fb8fb0bd706455d981c14bfd8ab43cc098910a6a3b58b8bd63'
B99_SHA='860d76b615552042303591c0c64b7d6744c65a7c2e12883f754d58e36a8120ee'
WINDOWS_SHA='96c4a499e7b4c7271b931325801393b0cb84e3c35297cc62e6272f5c6c2d54aa'
ORD='parquet_physical_ordinal'
MONEY={
    'AssetGrowth_q':(('assets',0),('assets',12)),
    'OPLeverage_q':(('sgna',0),('cor',0),('assets',0)),
    'sgr_q':(('revenue',0),('revenue',12)),
    'CapTurnover_q':(('revenue',0),('assets',3)),
    'GPlag_q':(('assets',3),('revenue',0),('cor',0)),
    'OperProfRDLagAT_q':(('revenue',0),('cor',0),('sgna',0),('rnd',0),('assets',3)),
}
FORMULA={
    'AssetGrowth_q':('(assets0-assets12)/assets12',lambda q:(q['assets',0]-q['assets',12])/q['assets',12]),
    'OPLeverage_q':('(sgna0+cor0)/assets0',lambda q:(q['sgna',0]+q['cor',0])/q['assets',0]),
    'sgr_q':('revenue0/revenue12-1',lambda q:q['revenue',0]/q['revenue',12]-1),
    'CapTurnover_q':('revenue0/assets3',lambda q:q['revenue',0]/q['assets',3]),
    'GPlag_q':('(revenue0-cor0)/assets3',lambda q:(q['revenue',0]-q['cor',0])/q['assets',3]),
    'OperProfRDLagAT_q':('(revenue0-cor0-sgna0+rnd0)/assets3',
                        lambda q:(q['revenue',0]-q['cor',0]-q['sgna',0]+q['rnd',0])/q['assets',3]),
}

def need(ok,why):
    if not ok:
        raise ValueError(why)

def pin(path,raw=None):
    p=Path(path)
    raw=p.read_bytes() if raw is None else raw
    return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())

def own_input(path,spec):
    p=Path(path)
    need(p.is_relative_to(B99) and p.resolve()==p,'B99_OWN_EXISTING_CHECKPOINT_ONLY')
    b=p.read_bytes()
    need(pin(p,b)==spec,'CHECKPOINT_BYTES')
    return b

def jsonl(buf):
    with gzip.GzipFile(fileobj=io.BytesIO(buf)) as f:
        return [json.loads(line) for line in f]

def month(day):
    return day.year*12+day.month-1

def label(m):
    return f'{m//12:04d}{m%12+1:02d}'

def carries(report,filing,target):
    r,f=month(report),month(filing)
    start=max(r+3,f)
    return f-r<=6 and start<=target<=start+2

def overlap_winner(rows):
    # Source quarterly monthly panel uses last datadate after sort within gvkey/month.
    return max(rows,key=lambda r:r['reportperiod'])

def artificial():
    earlier=dict(reportperiod=date(2020,6,30),filing=date(2020,11,18),value=100)
    later=dict(reportperiod=date(2020,9,30),filing=date(2020,11,20),value=140)
    december=month(date(2020,12,1))
    fit=[r for r in (earlier,later) if carries(r['reportperiod'],r['filing'],december)]
    checks=[]
    if min(fit,key=lambda r:r['reportperiod'])['value']==100 and overlap_winner(fit)['value']==140:
        checks.append('overlapping_distinct_start_months_choose_latest_report')
    earlier['filing']=date(2020,12,4)
    fit=[r for r in (earlier,later) if carries(r['reportperiod'],r['filing'],december)]
    if len(fit)==2 and overlap_winner(fit)['value']==140:
        checks.append('same_availability_start_chooses_latest_report')
    bad=later|{'value':None}
    if overlap_winner([earlier,bad])['value'] is None:
        checks.append('unknown_latest_report_is_not_replaced_by_older_good')
    if not carries(date(2020,6,30),date(2021,1,4),month(date(2021,1,1))):
        checks.append('beyond_six_months_excluded')
    need(len(checks)==4,'ARTIFICIAL_BOUNDARIES')
    return checks

def candidates(rows,native,field,wanted,score,days,times,notices):
    grouped=defaultdict(list)
    unclocked=[]
    for row in rows:
        f,q,e=row['fact'],row['quality'],row['evidence']
        if f['dimension']!='ARQ':
            continue
        d=date.fromisoformat(f['date'])
        rp=date.fromisoformat(f['reportperiod'])
        loc=e['source_key_locator']
        direct=[c for c in e['candidate_native_states'] if c['requested_native_id']==native]
        if not direct or e['decoded_native_id']!=native:
            continue
        if not e['research_assumed_available_at']:
            if d<=score.date() and rp<=d and carries(rp,d,wanted):
                unclocked.append(f[ORD])
            continue
        native_at=datetime.fromisoformat(e['research_assumed_available_at'])
        model=bisect_right(days,d)
        need(model<len(times) and native_at==times[model] and e['availability_model_status']==
             'AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION','EXACT_NATIVE_FILE_CLOCK')
        if native_at>score:
            continue
        valid=(e['source_key_context_equal'] and
             tuple(f[k] for k in ('ticker','dimension','date','reportperiod'))==tuple(loc[f'k{i}'] for i in range(4)) and
             len(direct)==1 and direct[0]['relation_state']=='DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY' and
             direct[0]['current_snapshot_ticker_match'] is True and re.fullmatch('[A-Z]{3}',direct[0]['snapshot_currency'] or '') and
             f['native_key_state']=='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME' and f['public_date']==f['date']
             and f['revision_state']=='AR' and f['history_use_restriction']==0 and f['row_issue_mask']&768==0 and
             all(q[k]==q['domain__'+k]==0 for k in ('ticker','dimension','date','reportperiod','fiscalperiod'))
             and re.fullmatch(r'\d{4}-Q[1-4]',f['fiscalperiod'] or ''))
        grouped[rp].append((d,native_at,row,bool(valid),direct[0]['snapshot_currency']))
    need(not unclocked,'RELEVANT_UNCLOCKED_CANDIDATE_NEEDS_TRACE')
    chosen=[]
    for rp,versions in sorted(grouped.items()):
        filing=max(x[0] for x in versions)
        if not carries(rp,filing,wanted):
            continue
        winners=[x for x in versions if x[0]==filing]
        need(len(winners)==1,'AMBIGUOUS_LATEST_FILE_IN_AFFECTED_WINDOW')
        d,native_at,row,valid,currency=winners[0]
        f,q,e=row['fact'],row['quality'],row['evidence']
        need(valid,'LATEST_NATIVE_CONTEXT_NOT_QUALIFIED')
        flag,domain=q[field],q['domain__'+field]
        if flag == 0 and domain==0:
            n=F(f[field])
        else:
            need(flag in (1,2,3) and domain==0 and f[field] is None,'LATEST_FIELD_VALUE_UNUSABLE')
            n=None
        for no in notices:
            nd=date.fromisoformat(no['source_fields']['filing_date'])
            i=bisect_right(days,nd)
            need(i>=len(times) or not (d<nd and times[i]<=score),'DEPENDENT_SCOPE_NOTICE_UNRESOLVED')
        m=max(month(rp)+3,month(d))
        i=bisect_right(days,date(m//12,m%12+1,1))
        need(i<len(times) and times[i]<=score,'MODEL_CLOCK_AS_OF_CUTOFF')
        chosen.append(dict(reportperiod=rp,filing=d,native_clock=native_at.isoformat(),carry_month_start=label(m),
            carry_month_end=label(m+2),model_start_clock=times[i].isoformat(),ordinal=f[ORD],
            raw_source_row_group=f['source_row_group'],raw_source_row_offset=f['source_row_offset'],
            key_locator=e['source_key_locator'],value=n,amount_token=f[field],
            earlier_visible_filing_ordinals=sorted(z[2]['fact'][ORD] for z in versions if z[0]<d),
            dimension='ARQ',currency_snapshot=currency,parse_flag=flag,domain_flag=domain,
            actual_available_at=None,actual_published_at=None))
    return chosen

def main():
    raw=SAMPLE_DIFF.read_bytes()
    need(pin(SAMPLE_DIFF,raw)['sha256']==SAMPLE_DIFF_SHA,'ROOT_KEYS_AUTHORITY')
    diffs=json.loads(raw)['differences']
    targets={tuple(d['key']) for d in diffs}
    del diffs,raw
    need(len(targets)==8 and {x[0].split(':')[-1] for x in targets}==set(MONEY),'DIFFERENCE_KEY_SET')
    mp=pin(B99/'delivery_manifest.json')
    need(mp['sha256']==B99_SHA,'UNCHANGED_B99_MANIFEST')
    m={p['path']:p for p in json.loads(Path(mp['path']).read_bytes())['files']}
    def b99(rel):
        path=B99/rel
        return own_input(path,m[str(path)])
    cp=json.loads(b99('actual_prepared/INPUT_CHECKPOINT.json'))
    row_ref=cp['rows']
    ref=cp['reference']
    allrows=jsonl(own_input(row_ref['path'],row_ref))
    refdata=json.loads(own_input(ref['path'],ref))
    days=[date.fromisoformat(d) for d,_ in refdata['calendar']]
    times=[datetime.fromisoformat(t) for _,t in refdata['calendar']]
    expected={}
    for row in jsonl(b99('expected_rows.ndjson.gz')):
        key=tuple(row[k] for k in ('source_id','security_id','period_id','signal_available_at'))
        if key in targets:
            expected[key]=row
    need(len(expected)==8,'B99_OWN_EXPECTED_KEYS')
    wraw=(D94/'source_windows.json').read_bytes()
    wp=pin(D94/'source_windows.json',wraw)
    need(wp['sha256']==WINDOWS_SHA,'PUBLIC_FROZEN_FORMULA_WINDOWS')
    specs={a['source_id']:a for a in json.loads(wraw)['source_windows']}
    src=UPSTREAM.read_bytes()
    lines=src.decode().splitlines()
    need('Prefer the latest report where quarterly availability windows overlap' in lines[189]
         and ".sort(['gvkey', 'time_avail_m', 'datadate'])" in lines[192]
         and '.last()' in lines[194],'SOURCE_OVERLAP_TIE_BREAK')
    code=b99('mixed_oracle.py').decode().splitlines()
    need('grid.setdefault(m,{}).setdefault(f,cell)' in code[275],'B99_FIRST_BY_REPORTDATE')
    used_specs={}
    traced=[]
    cache={}
    for key in sorted(targets):
        s,n,p,clock=key
        name=s.split(':')[-1]
        card=specs[s]
        desired=MONEY[name]
        orig_refs={(x['field'],x['lag_calendar_months']) for x in card['required_inputs'] if x['dimension']=='ARQ'}
        need(orig_refs==set(desired),'ORIGINAL_LITERAL_LAG_AND_DIMENSION')
        srcpin=card['original_source']
        if s not in used_specs:
            need(pin(srcpin['path'])==srcpin,'PUBLIC_ORIGINAL_FORMULA_HASH')
            used_specs[s]=srcpin
        target=month(date(int(p[:4]),int(p[4:]),1))
        score=datetime.fromisoformat(clock)
        old=expected[key]
        need(old['state']=='FINITE','B99_FINITE_EXPECTATION')
        idx={(r['requested_field'],r['requested_calendar_lag']):r for r in old['used']}
        old_amt,new_amt={},{}
        dep=[]
        for f,lag in desired:
            memo=n,f,lag
            if memo not in cache:
                cache[memo]=candidates(allrows,n,f,target-lag,score,days,times,
                      [no for no in refdata['notices'] if no['snapshot_notice_native_id']==n])
            xs=cache[memo]
            need(xs,'MISSING_RELEVANT_REGISTERED_QUARTER')
            first=min(xs,key=lambda a:a['reportperiod'])
            last=overlap_winner(xs)
            need(idx[f,lag]['source_ordinals']==[first['ordinal']],'B99_DEPENDS_ON_FIRST_REPORT')
            zero=(name,f) in {('OPLeverage_q','sgna'),('OperProfRDLagAT_q','rnd')}
            need(all(a['value'] is not None or zero for a in (first,last)),
                 'EXPLICIT_SOURCE_NULL_POLICY_FOR_AFFECTED_KEYS')
            old_amt[f,lag]=first['value'] if first['value'] is not None else F(0)
            new_amt[f,lag]=last['value'] if last['value'] is not None else F(0)
            dep.append(dict(field=f,calendar_lag=lag,projected_month=label(target-lag),
                         changed_report=first['ordinal']!=last['ordinal'],
                         b99_physical_ordinal=first['ordinal'],source_policy_physical_ordinal=last['ordinal'],
                         candidates=xs))
        formula,func=FORMULA[name]
        before,after=func(old_amt),func(new_amt)
        need(before==F(old['raw_exact']) and after!=before,'EIGHT_INDEPENDENT_LITERAL_DIFFERENCES')
        need(any(j['changed_report'] for j in dep),'OVERLAP_DISTINGUISHES_KEY')
        traced.append(dict(key=key,literal_formula=formula,all_inputs=dep,
                           frozen_b99_exact=before,newest_datadate_literal_exact=after))
    checks=artificial()
    out=HERE/'local_case_lineage_and_exact_amounts.json'
    with out.open('x',encoding='utf-8') as f:
        json.dump(traced,f,default=str,ensure_ascii=False,indent=2);f.write('\n')
    rp=HERE/'finding.json'
    with rp.open('x',encoding='utf-8') as f:
        json.dump(dict(status='B99_OVERLAP_PRECEDENCE_DEFECT_REPRODUCED_EIGHT_KEYS',
            original_source=pin(UPSTREAM,src),original_lines=[190,191,192,193,194,195],
            B99_bug_file=m[str(B99/'mixed_oracle.py')],B99_bug_line=276,checked_keys=8,
            checked_natives=len({r['key'][1] for r in traced}),literal_formulas=list(MONEY),
            altered_fields={':'.join(r['key'][:2]):[(d['field'],d['calendar_lag']) for d in r['all_inputs']
                               if d['changed_report']] for r in traced},
            artifact=pin(out),public_windows=wp,formula_source_pins=used_specs,original_source_opens=0,
            original_709_prepared_opens=0,producer_result_opens=0,controller_diff_fields_used=['key'],
            prior_B99_numbers_used_only_for_checking_reproduction=True,
            public_checks=checks,pid=os.getpid(),effects=False),f,ensure_ascii=False,indent=2)
        f.write('\n')
    print(f'B105_PASS pid={os.getpid()} keys={len(traced)} public_checks={len(checks)} producer_body=0 original709=0')

if __name__=='__main__':
    main()

