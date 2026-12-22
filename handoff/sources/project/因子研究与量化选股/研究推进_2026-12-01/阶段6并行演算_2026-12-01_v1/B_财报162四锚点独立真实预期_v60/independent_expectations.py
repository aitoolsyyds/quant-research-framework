"""Producer-independent as-of reconstruction and three exact-rational financial oracles."""
from bisect import bisect_right
from calendar import monthrange
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
from time import monotonic
from zoneinfo import ZoneInfo
import csv
import gzip
import io
import json
import os
import re
import resource
import sys
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

from stage_inputs import C, C_SHA, H, save

ORD='parquet_physical_ordinal'
EXACT=('OSAP:2026.10:AssetGrowth','JKP153:cash_at','JKP153:ebit_sale')
THREETYPES=('FINITE','SOURCE_NULL','HELD')
CAP=dict(control=32<<20,combined=64<<20,output=32<<20,rss=1<<30)
summary={}
open_paths={}
known_paths=set()
control=0
decoded=0


def need(ok,context):
    if not ok:
        raise ValueError(context)


def ts(s):
    r=datetime.fromisoformat(s)
    need(r.tzinfo is not None,'AWARE_INPUT_REQUIRED')
    return r.astimezone(timezone.utc)


def sha(v):
    return sha256(v).hexdigest()


def canon(o):
    return json.dumps(o,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def cap(add=0):
    need(sum(open_paths.values())+decoded+add<=CAP['combined'] and control<=CAP['control'] and rss()<=CAP['rss'],
         'B60_ENCODED_DECODED_CONTROL_OR_RSS_BOUND')


def audit(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    root=H.parent.parents[1]
    if p.is_relative_to(root):
        if args[2]&(os.O_CREAT|os.O_WRONLY|os.O_TRUNC|os.O_RDWR):
            need(p.is_relative_to(H),'WRITE_OUTSIDE_B60')
        else:
            need(p in known_paths or p.is_relative_to(H),'UNAPPROVED_PROJECT_READ:'+str(p))


def immutable(p,digest):
    global control
    known_paths.add(p)
    b=p.read_bytes()
    need(sha(b)==digest,'CONTROL_PIN:'+p.name)
    control+=len(b)
    cap()
    return b


def indexed(rows):
    m={}
    for x in rows:
        o=x[ORD]
        need(type(o) is int and o>=0 and o not in m,'EXACT_NON_NULL_PHYSICAL_ORDINAL')
        m[o]=x
    return m


def checkpoint(contract):
    global decoded
    pins={Path(x['path']).name:x for x in (*contract['physical_inputs'],*contract['reference_inputs'])}
    info=json.loads((H/'checkpoint_complete.json').read_bytes())
    need(len(info['files'])==len(pins)==8 and info['original_bytes']==1_403_273 and
         info['contract_sha256']==C_SHA,'EXACT_CHECKPOINT')
    packet={}
    for x in info['files']:
        name=x['name']
        p=H/'checked_inputs'/name
        pin=pins[name]
        raw=p.read_bytes()
        need((len(raw),sha(raw))==(pin['bytes'],pin['sha256'])==(x['bytes'],x['sha256'])
             and x['original_path']==pin['path'],'LOCAL_CHECKPOINT_IDENTITY')
        open_paths[str(p)]=len(raw)
        if p.suffix=='.parquet':
            t=pq.read_table(pa.BufferReader(raw),use_threads=False)
            need(t.schema.field(ORD).type==pa.int64() and len(t)==722,'PARQUET_ROW_OR_AXIS_DRIFT')
            decoded+=t.nbytes
            packet[name]=indexed(t.to_pylist())
        elif p.suffix=='.ndjson':
            decoded+=len(raw)
            packet[name]=indexed([json.loads(x) for x in raw.splitlines()])
        elif p.suffix=='.gz':
            with gzip.GzipFile(fileobj=io.BytesIO(raw)) as f:
                inflated=f.read((8<<20)+1)
            need(len(inflated)<=8<<20,'CALENDAR_DECODE_CAP')
            decoded+=len(inflated)
            packet[name]=list(csv.DictReader(io.StringIO(inflated.decode('utf-8-sig'))))
        else:
            packet[name]=json.loads(raw)
            decoded+=len(raw)
        cap()
    return packet


def mo(d):
    return 12*d.year+d.month-1


def monthtext(m):
    return f'{m//12:04d}-{m%12+1:02d}'


def fiscal(fp,m):
    match=re.fullmatch(r'([0-9]{4})-Q([1-4])',fp)
    if not match:
        return None
    y,q=map(int,match.groups())
    return y*4+q,(m%12+3*(4-q))%12


def by_month(reports,dim):
    rows={}
    for (d,rp),record in reports.items():
        if d==dim:
            m=mo(rp)
            need(m not in rows,'AMBIGUOUS_REPORT_MONTH_IN_ORACLE')
            rows[m]=record
    return rows


def qwindow(axis,m):
    expected=sorted(k for k in axis if k<=m)[-4:]
    labels=[fiscal(axis[k]['fiscalperiod'],k) for k in expected]
    last=fiscal(axis[m]['fiscalperiod'],m)
    good=(len(labels)==4 and last is not None and all(x is not None for x in labels)
          and [x[0] for x in labels]==list(range(last[0]-3,last[0]+1))
          and len({x[1] for x in labels})==1)
    return expected,good


def all_inputs(x, money):
    facts=x['candidate_facts.parquet']; qs=x['candidate_field_quality.parquet']; cs=x['candidate_clock.parquet']
    es=x['identity_clock_notice.ndjson']
    need(set(facts)==set(qs)==set(cs)==set(es) and len(facts)==722,'EXACT_FOUR_ORDINAL_CENSUS')
    cal={date.fromisoformat(e['session_date']):ts(e['close']) for e in x['XNAS_alias_schedule_1971_2026.csv.gz']}
    days=sorted(cal)
    def nextclose(d):
        i=bisect_right(days,d)
        return cal[days[i]] if i<len(days) else None
    snapshots=x['identity_route_evidence.json']
    need(set(x['ticker_routes.json'])==set(snapshots),'EXACT_D55_SCOPE')
    notes=[]
    for n in x['notice_candidates.json']['selected']:
        sid=n['snapshot_notice_native_id']
        fi=n['source_fields']
        need(fi['affected_periods'].startswith('UNKNOWN') and fi['affected_concepts'].startswith('UNKNOWN'),
            'DO_NOT_BUILD_EXACT_NOTICE_FROM_SCOPE_ONLY')
        d=date.fromisoformat(fi['filing_date'])
        if sid:
            need(sid=='SHARADAR:'+fi['permaticker'],'NOTICE_NATIVE_LINK')
            notes.append(dict(native_id=sid,filing_day=d,clock=nextclose(d),record=int(n['source_csv_record_number'])))
    source=[]
    candidates=defaultdict(list)
    all_lineage=[]
    direct=held=0
    for o,f in sorted(facts.items()):
        q,c,e=qs[o],cs[o],es[o]
        at=c['research_assumed_available_at']
        rp,filing,dim=f['reportperiod'],f['date'],f['dimension']
        dec='SHARADAR:'+str(f['native_security_id'])
        clauses=e['candidate_native_states']
        k=e['source_key_locator']
        need(len(clauses)==1 and e['decoded_native_id']==dec and k[ORD]==o and e['source_key_context_equal'] is True,
            'ACCEPTED_D57_CANDIDATE_BINDING')
        claim=clauses[0];target=claim['requested_native_id']
        need(k['candidate_security_ids']==[target] and
             (f['ticker'],dim,filing.isoformat(),rp.isoformat())==tuple(k[key] for key in ('k0','k1','k2','k3')),
             'PHYSICAL_SOURCE_KEY_DRIFT')
        need(f['public_date']==filing and rp<=filing and dim in ('ARY','ARQ') and f['revision_state']=='AR' and
             all(c[k] is None and e[k] is None for k in ('actual_available_at','actual_published_at'))
             and e['source_ar_public_date']==filing.isoformat() and at==nextclose(filing)==ts(e['research_assumed_available_at']),
            'AR_AND_SEPARATE_STRICT_NEXT_SESSION_CLOCK')
        is_direct=target==dec
        if is_direct:
            direct+=1
            snap=[r for r in snapshots[target]['master_rows'] if r['current_ticker']==f['ticker']]
            need(len(snap)==1 and claim['relation_state']=='DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY'
                 and claim['snapshot_currency']==snap[0]['currency_snapshot'] and claim['historical_currency_and_identity_proven'] is False,
                 'DIRECT_SNAPSHOT_ONLY')
        else:
            held+=1
            need(claim['relation_state']=='HELD_DECODED_NATIVE_DIFFERS','CROSS_NATIVE_NOT_BINDABLE')
        scoped_valid=(is_direct and f['native_key_state']=='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME'
            and f['history_use_restriction']==0 and f['row_issue_mask']&768==0
            and all(q[k0]==q['domain__'+k0]==0 for k0 in ('ticker','dimension','date','reportperiod','fiscalperiod'))
            and re.fullmatch(r'\d{4}-FY' if dim=='ARY' else r'\d{4}-Q[1-4]',f['fiscalperiod'])
            and re.fullmatch('[A-Z]{3}',claim['snapshot_currency'] or '') is not None)
        ordered=dict(ordinal=o,target=target,decoded=dec,ticker=f['ticker'],dimension=dim,rp=rp,filing=filing,clock=at,
                     fiscalperiod=f['fiscalperiod'],currency=claim['snapshot_currency'],direct=is_direct,eligible=bool(scoped_valid),
                     values={name:f[name] for name in money},flags={name:(q[name],q['domain__'+name]) for name in money})
        candidates[target].append(ordered)
        all_lineage.append(dict(ordinal=o,requested_native_id=target,decoded_native_id=dec,dimension=dim,reportperiod=rp.isoformat(),
          filing_day=filing.isoformat(),model_clock=at.isoformat(),actual_publication=None,actual_availability=None,
          fiscalperiod=f['fiscalperiod'],snapshot_currency=claim['snapshot_currency'],historical_currency_or_issuer_certified=False,
          native_status=claim['relation_state'],native_row_eligible_for_snapshot_context=bool(scoped_valid),
          source_locator={'raw_rg':f['source_row_group'],'raw_offset':f['source_row_offset'],'source_ordinal':o,
                          'key_part':k['part_id'],'key_source':k['key_source_path'],'key_sha256':k['key_source_sha256'],
                          'key_rg':k['key_rg'],'key_row_in_rg':k['key_row_in_rg'],'key_row_in_file':k['key_row_in_file']},
          source_notice_record_numbers=e['notice_candidate_source_record_numbers']))
    need((direct,held)==(609,113),'D57_DIRECT_MISMATCH_COUNT')
    return candidates,all_lineage,notes,nextclose


def build_case(rows,score,notes,money):
    grouped=defaultdict(list)
    for row in rows:
        if row['direct'] and row['clock']<=score:
            grouped[row['dimension'],row['rp']].append(row)
    catalog={}
    for key,group in sorted(grouped.items()):
        final_day=max(r['filing'] for r in group)
        final=[r for r in group if r['filing']==final_day]
        visible_labels={r['fiscalperiod'] for r in group if r['eligible']}
        visible_currencies={r['currency'] for r in group if r['eligible']}
        old=final[0]
        cells={}
        for field in money:
            flag,domain=old['flags'][field]
            cell=dict(ord=[r['ordinal'] for r in final],clock=max(r['clock'] for r in final),
                      state='VALID',reason='LATEST_ELIGIBLE_AR_FILING_DAY',ratio=None,notice_refs=[])
            value=old['values'][field]
            if len(final)!=1 or not old['eligible'] or len(visible_labels)>1 or len(visible_currencies)>1:
                cell.update(state='HELD',reason='AMBIGUOUS_OR_UNBOUND_LATEST_NATIVE_VINTAGE')
            elif domain!=0 or flag>=4:
                cell.update(state='HELD',reason='LATEST_FIELD_PARSE_OR_DOMAIN_REJECTED')
            elif flag in (1,2,3) and value is None:
                cell.update(state='SOURCE_NULL',reason='EXPLICIT_SOURCE_FIELD_NULL_AT_SELECTED_VINTAGE')
            elif flag!=0 or not isinstance(value,Decimal) or not value.is_finite():
                cell.update(state='HELD',reason='FIELD_TOKEN_OR_QUALITY_UNPROVED')
            else:
                active=[n for n in notes if n['native_id']==old['target'] and n['clock'] and n['clock']<=score
                        and old['filing']<n['filing_day']]
                if active:
                    cell.update(state='HELD',reason='PRIOR_SELECTED_FILING_NONRELIANCE_SCOPE_UNRESOLVED',
                                notice_refs=sorted(n['record'] for n in active),clock=max(cell['clock'],*(n['clock'] for n in active)))
                else:
                    cell['ratio']=Fraction(value)
            cells[field]=cell
        catalog[key]=dict(fiscalperiod=old['fiscalperiod'], report_date=key[1], visible=[r['ordinal'] for r in group],
                          visible_clocks={str(r['ordinal']):r['clock'].isoformat() for r in group},
                          latest_ordinals=[r['ordinal'] for r in final], latest_filing=final_day,
                          first_clock=min(r['clock'] for r in group),cells=cells)
    return catalog


def exact_ref(m,field,report):
    cell=report['cells'][field]
    return dict(month=monthtext(m),field=field,report_period=report['report_date'].isoformat(),
                source_ordinals=cell['ord'], latest_input_assumed=cell['clock'].isoformat(),
                field_state=cell['state'],reason=cell['reason'],notice_record_numbers=cell['notice_refs'])


def branch(state,reason,refs=(),value=None,anchor=None,report=None):
    return dict(state=state,reason=reason,refs=list(refs),value=value,model_clock=anchor,report=report)


def formula(sid,t,score,catalog,model):
    if sid==EXACT[0]:
        year=by_month(catalog,'ARY')
        def picked(at):
            return max((m for m in year if 6<=at-m<=17),default=None)
        cur,lag=picked(t),picked(t-12)
        refs=[exact_ref(m,'assets',year[m]) for m in (cur,lag) if m is not None]
        clocks=[model(m+6,True) for m in (cur,lag) if m is not None]
        if any(a>score for a in clocks):
            return branch('HELD','AUTHOR_MODEL_CLOCK_AFTER_SIGNAL',refs,anchor=max(clocks))
        if cur is None or lag is None:
            return branch('HELD','UNPROVED_ANNUAL_REPORT_COVERAGE',refs,anchor=max(clocks,default=None))
        cv,lv=(year[m]['cells']['assets'] for m in (cur,lag))
        if any(x['state']=='HELD' for x in (cv,lv)):
            return branch('HELD','SELECTED_ANNUAL_CELL_HELD',refs,anchor=max(clocks))
        if cv['ratio'] is None or lv['ratio'] in (None,0):
            state='SOURCE_NULL' if (lv['ratio']==0 or all(x['state'] in ('SOURCE_NULL','VALID') for x in (cv,lv))) else 'HELD'
            return branch(state,'ASSET_GROWTH_MISSING_VALUE_OR_ZERO_BASE',refs,anchor=max(clocks))
        return branch('FINITE','ANNUAL_MONTH_GRID_12_MONTH_GROWTH',refs,(cv['ratio']-lv['ratio'])/lv['ratio'],max(clocks))

    def separate(dim):
        ax=by_month(catalog,dim)
        m=max((x for x in ax if 4<=t-x<=18),default=None)
        if m is None:
            return branch('SOURCE_NULL','NO_VISIBLE_ACTIVE_BRANCH')
        target=ax[m]
        report=target['report_date'].isoformat()
        when=model(m+4,False)
        fields=('cashneq','assets') if sid==EXACT[1] else ('ebit','revenue')
        def result(state,reason,refs=(),value=None):
            return branch(state,reason,refs,value,when,report)
        if when>score:
            return result('HELD','AUTHOR_MODEL_CLOCK_AFTER_SIGNAL')
        w=[m]
        if sid==EXACT[2] and dim=='ARQ':
            w,good=qwindow(ax,m)
            if not good:
                return result('HELD','STRICT_FOUR_DISCRETE_FISCAL_QUARTERS_NOT_PROVED',
                              [exact_ref(k,f,ax[k]) for f in fields for k in w])
        refs=[]
        sums=[]
        for f in fields:
            inn=[ax[k]['cells'][f] for k in w]
            refs.extend(exact_ref(k,f,ax[k]) for k in w)
            if any(x['state']=='HELD' for x in inn):
                return result('HELD','FIELD_BLOCKED_AT_LATEST_VINTAGE',refs)
            if any(x['state']=='SOURCE_NULL' for x in inn):
                if (len(w)==4 and ax[m]['fiscalperiod'].endswith('Q4')) or f in ('assets','ebit'):
                    return result('HELD','SOURCE_HELPER_OR_Q4_FALLBACK_NOT_BOUND',refs)
                return result('SOURCE_NULL','EXPLICIT_SOURCE_FIELD_NULL',refs)
            sums.append(sum((x['ratio'] for x in inn),Fraction(0)))
        a,b=sums
        if sid==EXACT[1] and a<0:
            return result('SOURCE_NULL','NEGATIVE_CASH_SANITIZED',refs)
        if b<0:
            return result('HELD','NEGATIVE_ASSETS_OR_REVENUE_HELPER_UNBOUND',refs)
        if b==0:
            return result('SOURCE_NULL','ZERO_DENOMINATOR',refs)
        return result('FINITE','EXACT_NATIVE_RATIO',refs,a/b)
    a,q=separate('ARY'),separate('ARQ')
    ad,qd=a['report'],q['report']
    if a['state']=='FINITE' and ((qd and ad and qd<=ad) or (qd is None and q['state']=='SOURCE_NULL')):
        chosen,kept=a,['ARY']
    elif q['state']=='FINITE' and ((ad and qd and qd>ad) or a['state']=='SOURCE_NULL'):
        chosen,kept=q,['ARQ'] if ad is None or (qd and qd>ad) else ['ARY','ARQ']
    elif a['state']=='FINITE':
        chosen,kept=(a,['ARY','ARQ']) if q['state']=='SOURCE_NULL' else (q,['ARQ'])
    elif a['state']=='SOURCE_NULL':
        chosen,kept=q,['ARQ'] if ad is None else ['ARY','ARQ']
    else:
        chosen,kept=a,['ARY','ARQ'] if qd and (ad is None or qd>ad) else ['ARY']
    if chosen['state']=='SOURCE_NULL' and all(x['report'] is None for x in (a,q)):
        chosen=branch('HELD','UNPROVED_NATIVE_REPORT_COVERAGE')
    return dict(chosen,branches={'ARY':a,'ARQ':q},required_branches=kept)


def wire(o):
    if isinstance(o,Fraction):
        return str(o)
    if isinstance(o,(date,datetime)):
        return o.isoformat()
    if isinstance(o,dict):
        return {k:wire(v) for k,v in o.items()}
    if isinstance(o,(list,tuple)):
        return [wire(v) for v in o]
    return o


def emit_rows(name, rows):
    p=H/name
    need(not p.exists(),'EXPECTATION_OUTPUT_ALREADY_EXISTS')
    partial=p.with_name(p.name+'.partial')
    h=sha256()
    n=0
    with partial.open('xb') as raw:
        with gzip.GzipFile(filename='',fileobj=raw,mode='wb',mtime=0,compresslevel=6) as z:
            for row in rows:
                b=canon(wire(row))+b'\n'
                h.update(b)
                z.write(b)
                n+=1
        raw.flush();os.fsync(raw.fileno())
    check_size=sum(x.stat().st_size for x in H.rglob('*') if x.is_file())
    need(check_size<=CAP['output'],'EXPECTATION_OUTPUT_BOUND')
    partial.rename(p)
    return dict(path=name,rows=n,content_sha256=h.hexdigest(),compressed_sha256=sha(p.read_bytes()),bytes=p.stat().st_size)


def run(t):
    c=json.loads(immutable(C,C_SHA))
    packets=checkpoint(c)
    money=tuple(name for name,t in c['schemas']['candidate_facts.parquet']['schema'].items() if t=='decimal256(76, 18)')
    need(len(money)==30,'EXACT_NATIVE_DECIMAL_COLS')
    by_sid,lineage,notes,close=all_inputs(packets,money)
    def model(m,first):
        y,u=divmod(m,12)
        d=date(y,u+1,1 if first else monthrange(y,u+1)[1])
        return close(d)
    specs={r['source_id']:r for r in c['sources']}
    expected=[]; context=[]; visible_tally=Counter();state_counts=Counter(); exact_summary=Counter()
    for anchor in c['anchors']:
        period=anchor['period_id']; score=ts(anchor['primary_decision_at']); tmo=mo(date.fromisoformat(anchor['last_session']))
        for sid in anchor['security_ids']:
            data=by_sid[sid]
            reports=build_case(data,score,notes,money)
            qaxis=by_month(reports,'ARQ')
            visible=[x for x in data if x['direct'] and x['clock']<=score]
            bad=[x['ordinal'] for x in data if not x['direct'] and x['clock']<=score]
            all_reports=[dict(dimension=k[0],reportperiod=k[1],**v) for k,v in reports.items()]
            context.append(dict(case=sid+'@'+period,native=sid,period=period,score_at=score,role='SNAPSHOT_NATIVE_ONLY',
                actual_published=None,actual_available=None,visible_direct_ordinal_count=len(visible),visible_mismatch_ordinals=bad,
                reports=all_reports,AR_month_grid={dim:sorted(map(monthtext,by_month(reports,dim))) for dim in ('ARY','ARQ')},
                ARQ_four_quarter_windows={monthtext(m):dict(months=list(map(monthtext,qwindow(qaxis,m)[0])),
                      continuous=qwindow(qaxis,m)[1]) for m in sorted(qaxis)}))
            for r in all_reports:
                visible_tally.update(cell['state'] for cell in r['cells'].values())
            for source,spec in specs.items():
                key=[source,period,sid,spec['component_id']]
                base=dict(key=key,context=sid+'@'+period,origin='REAL_INPUT_INDEPENDENT_EXPECTATION',value_kind='rational_exact',
                     effective_fields=spec['effective_fields'],additional_preparation_fields=spec['additional_preparation_fields'],
                     source_version=spec['source_version'],project_version=spec['project_version'],parameters=spec['parameters'],
                     output_unit=spec['output_unit'],score_at=score,actual_published=None,actual_available=None)
                if not reports:
                    unique='HELD'
                    reason=('NO_PROVED_DIRECT_NATIVE_REPORT_AT_ANCHOR' if bad else 'NATIVE_REPORT_COVERAGE_UNPROVED')
                    out=dict(unique_state=unique,allowed_states=[unique],proof=reason,oracle=None)
                elif source in EXACT:
                    a=formula(source,tmo,score,reports,model)
                    # Exact finite witnesses require all actually traversed arithmetic dependencies to
                    # be bound. Other representatives retain the branch audit and allowed sets; this
                    # avoids claiming missingness behavior outside an independent literal derivation.
                    if a['state']=='FINITE':
                        need(a['value'] is not None,'FINITE_LITERAL_MUST_BE_EXACT')
                        out=dict(unique_state='FINITE',allowed_states=['FINITE'],proof='LITERAL_FRACTION_FULL_USED_BRANCH',oracle=a)
                        exact_summary[source]+=1
                    else:
                        out=dict(unique_state=None,allowed_states=list(THREETYPES),
                                 proof='INDEPENDENT_NONFINITE_BRANCH_WITNESS_NOT_UNIQUE_KEY_CLAIM',oracle=a)
                else:
                    out=dict(unique_state=None,allowed_states=list(THREETYPES),
                             proof='SCOPED_NATIVE_FIELDS_AND_VINTAGES_ONLY_NO_FULL_FORMULA_ORACLE',oracle=None)
                state_counts[out['unique_state'] or 'ALLOWED_SET_ONLY']+=1
                expected.append(dict(base,**out))
    keys=[tuple(z['key']) for z in expected]
    need(len(keys)==len(set(keys))==2592 and set(keys)==set(map(tuple,c['expected_keys'])) and len(context)==16,
         'EXACT_EXPECTATION_KEY_CENSUS')
    sub=[r for r in expected if tuple(r['key'][1:3])==('201801','SHARADAR:114116')]
    need(len(sub)==162 and all(r['unique_state']=='HELD' for r in sub),'114116_201801_IDENTITY_HELD')
    need(all(exact_summary[x]>0 for x in EXACT),'FINITE_LITERAL_WITNESSES_EACH_FAMILY')
    proof=[emit_rows('input_lineage.jsonl.gz',lineage),emit_rows('case_field_expectations.jsonl.gz',context),
           emit_rows('expected_keys.jsonl.gz',expected)]
    return dict(status='B60_PREDECLARED_INDEPENDENT_REAL_EXPECTATIONS',keys=len(keys),cases=len(context),raw_candidate_rows=722,
        native_direct=609,mismatched_native=113,all_114116_201801_held=162,
        expectation_key_set_sha256=sha(canon(sorted(keys))),field_vintage_cells=dict(visible_tally),
        key_state_scope=dict(state_counts),strict_literal_finite_by_formula=dict(exact_summary),outputs=proof,
        no_producer_imports=True,old_answers_read=0,original_input_reopened=0,source_raw_opens=0,effect_tests=0,elapsed=monotonic()-t)


if __name__=='__main__':
    started=monotonic()
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    sys.addaudithook(audit)
    try:
        summary=run(started)
    except BaseException:
        summary=dict(status='FAILED',exception=traceback.format_exc())
    summary.update(pid=os.getpid(),rss_bytes=rss(),control_bytes=control,checkpoint_encoded_bytes=sum(open_paths.values()),
               decoded_byte_budget=decoded,local_clock=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
               threads=[pa.cpu_count(),pa.io_thread_count()])
    save(H/'oracle_run_result.json',summary)
    print(json.dumps({k:summary[k] for k in ('status','pid','rss_bytes','checkpoint_encoded_bytes','decoded_byte_budget')},ensure_ascii=False))
    if summary['status']=='FAILED':
        raise SystemExit(summary['exception'])
    print(json.dumps({k:summary[k] for k in ('keys','key_state_scope','strict_literal_finite_by_formula')},ensure_ascii=False))
