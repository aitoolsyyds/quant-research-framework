"""Verify the three admitted reference objects and run D52's frozen key projection once."""
from bisect import bisect_right
from collections import Counter, defaultdict
import csv
from datetime import date, datetime, timezone
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import resource
import shutil
import sys
import types

HERE = Path(__file__).resolve().parent
PLAN = HERE.parent/'D_财报四锚点供给读集_v52'
OUT = HERE/'run_v2'
MANIFEST_SHA = '9b61f0b5c4aa066355400c3f9e9703fb99ce522806d38bb372c0fe584a3464cf'
PRIOR_SOURCE_BYTES = 14_687_360
REFS = {'security_master_native.csv':12672898,'financial_nonreliance_notices.csv':1904318,
        'XNAS_alias_schedule_1971_2026.csv.gz':110144}
ARC = 2**20
CONTROL_CAP = 8*ARC
SOURCE_CAP = 64*ARC
CONTROL = []
REFERENCES = []

def sha(raw):
    return hashlib.sha256(raw).hexdigest()

def need(ok, reason):
    if not ok:
        raise ValueError(reason)

def dump(path, obj):
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
    tmp.replace(path)

def stat_key(path):
    s = path.stat()
    return s.st_size,s.st_mtime_ns

def control(path,pin=None):
    n = path.stat().st_size
    need(sum(r['bytes'] for r in CONTROL)+n<=CONTROL_CAP,'control read cap')
    raw=path.read_bytes()
    receipt=dict(path=str(path),bytes=len(raw),sha256=sha(raw))
    CONTROL.append(receipt)
    need(pin is None or (receipt['bytes'],receipt['sha256'])==(pin['bytes'],pin['sha256']),f'control drift: {path}')
    return raw

def code(name,path,pin):
    module=types.ModuleType(name)
    module.__file__=str(path)
    sys.modules[name]=module
    exec(compile(control(path,pin),str(path),'exec'),module.__dict__)
    return module

def reference(pin):
    path=Path(pin['path'])
    expected=REFS[path.name]
    before=stat_key(path)
    need(before[0]==expected==pin['bytes'] and sum(x['bytes'] for x in REFERENCES)+expected<=sum(REFS.values()),
         f'reference size or scope drift: {path}')
    need(all(r['path']!=str(path) for r in REFERENCES),f'reference reopened: {path}')
    raw=path.read_bytes()
    receipt=dict(path=str(path),bytes=len(raw),sha256=sha(raw),mtime_ns=before[1])
    REFERENCES.append(receipt)
    need(len(raw)==expected and receipt['sha256']==pin['sha256'] and before==stat_key(path),
         f'reference stat or SHA drift: {path}')
    return raw

def rows(raw, required):
    stream=csv.DictReader(io.StringIO(raw.decode('utf-8-sig')))
    need(stream.fieldnames and required<=set(stream.fieldnames),f'expected input columns {required}, got {stream.fieldnames}')
    yield from enumerate(stream,2)

def token_list(text):
    # Related strings only yield candidates. They confer no class/entity or date bridge.
    return sorted({token for token in re.split(r'[\s,;|]+',text.strip())
                   if re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,30}',token)})

def identity(raw, targets):
    exact={s:[] for s in targets}
    claims=defaultdict(set)
    for ordinal,r in rows(raw,{'security_id','permaticker','ticker','relatedtickers'}):
        sid=r['security_id']
        label=r['ticker'].strip()
        if label:
            claims[label].add(sid)
        if sid in exact:
            need(sid=='SHARADAR:'+r['permaticker'],f'master native mismatch: {sid}')
            exact[sid].append(dict(csv_record_number=ordinal,current_ticker=label,relatedtickers_raw=r['relatedtickers'],
               currency_snapshot=r.get('currency'),cik_candidate=r.get('current_company_cik_candidate'),
               first_price=r.get('firstpricedate'),last_price=r.get('lastpricedate')))
    routes={}
    evidence={}
    for sid,samples in exact.items():
        options=defaultdict(list)
        for r in samples:
            if r['current_ticker']:
                options[r['current_ticker']].append('CURRENT_NATIVE_MASTER_TICKER')
            for alias in token_list(r['relatedtickers_raw']):
                if alias!=r['current_ticker']:
                    options[alias].append('RELATED_LABEL_UNVERIFIED_FILING_AND_CLASS_SCOPE')
        routes[sid]={'scope':'PARTIAL_TICKER_CANDIDATES' if options else 'UNRESOLVED',
                     'tickers':sorted(options), 'evidence':f'identity_route_evidence.json#{sid}'}
        evidence[sid]={'master_rows':samples,'ticker_candidate_paths':[
            dict(ticker=t,evidence=sorted(set(b)),current_master_security_id_claims=sorted(claims[t]))
            for t,b in sorted(options.items())],
            'historical_alias_and_entity_bridge':'UNVERIFIED',
            'absence_if_no_matched_key':'UNRESOLVED_NOT_SOURCE_NULL'}
    return routes,evidence

def notice_candidates(raw,targets,lookup):
    selected=[]
    scanned=0
    for line,r in rows(raw,{'permaticker','ticker_raw','ticker_canonical','filing_date','affected_periods','affected_concepts'}):
        scanned+=1
        sid='SHARADAR:'+r['permaticker']
        ticker_matches={column:sorted(lookup.get(r[column],())) for column in ('ticker_raw','ticker_canonical')}
        ids={v for members in ticker_matches.values() for v in members}
        if sid in targets:
            ids.add(sid)
        if ids:
            selected.append(dict(source_csv_record_number=line,candidate_security_ids=sorted(ids),
                        snapshot_notice_native_id=sid if sid in targets else None,
                        ticker_matches_by_source_field=ticker_matches,
                        notice_binding='CANDIDATES_ONLY_NATIVE_AND_TICKER_CLAIMS_SEPARATED',
                        source_fields=r))
    return {'input_notice_rows':scanned,'selected':selected,
            'policy':'No clearance presumed. Original concept/period scope and later D51 handling required.'}

def calendar(raw, anchors):
    reader=csv.DictReader(io.StringIO(gzip.decompress(raw).decode('utf-8-sig')))
    need(reader.fieldnames and 'close' in reader.fieldnames,'calendar close column')
    date_col=next((n for n in ('session_date','date','session') if n in reader.fieldnames),reader.fieldnames[0])
    dates,close=[],[]
    for r in reader:
        day=date.fromisoformat(r[date_col])
        clock=datetime.fromisoformat(r['close'])
        need(clock.tzinfo is not None and (not dates or day>dates[-1]),'invalid exchange clock/session order')
        dates.append(day)
        close.append(clock.astimezone(timezone.utc).isoformat())
    pairs=dict(zip(dates,close,strict=True))
    for x in anchors:
        last=date.fromisoformat(x['last_session'])
        n=bisect_right(dates,last)
        need(last in pairs and n<len(dates) and dates[n].isoformat()==x['decision_date']
             and close[n]==x['primary_decision_at'],'anchor calendar clock drift')
    return dates,close

def verify_spans(key_plan, io_log):
    expected=Counter((part['key_pin']['path'],s,n) for part in key_plan['parts']
                     for g in part['row_groups'] for s,n,_ in g['spans_by_column'])
    root=Path(key_plan['g5_root'])
    actual=Counter((str(Path(p).relative_to(root)),s,n) for p,s,n in io_log['reads'])
    need(expected==actual,'key read spans differ from planned one-time selected column pages')
    need(io_log['bytes']==key_plan['key_projected_compressed_bytes']
         and sum(c['physical_rows'] for c in io_log['commits'])==key_plan['g5_key_rows'],'key read totals')
    return len(actual)

def locators(key_plan,routes,evidence,dates,close,key_log):
    parts={p['part_id']:p for p in key_plan['parts']}
    anchors={r['period_id']:r for r in key_plan['anchors']}
    counts={sid:Counter() for sid in routes}
    coverage={period:{sid:Counter() for sid in anchor['security_ids']} for period,anchor in anchors.items()}
    cand_rows,ambiguous=0,0
    selected_parts={}
    output=OUT/'candidate_locators.ndjson'
    with output.open('x') as dst:
        for commit in key_log['commits']:
            if commit['file'] is None:
                continue
            part=parts[commit['part_id']]
            groups={g['rg']:g for g in part['row_groups']}
            path=OUT/'keys'/commit['file']
            raw=path.read_bytes()
            need(len(raw)==commit['bytes'] and sha(raw)==commit['sha256'],'candidate commit changes')
            candidates=[json.loads(line) for line in raw.splitlines()]
            need(len(candidates)==commit['selected'],'candidate commit count')
            selected_parts[commit['part_id']]=len(candidates)
            for r in candidates:
                s=r['parquet_physical_ordinal']
                group=groups[r['key_rg']]
                offset=s-group['ordinal_start']
                need(0<=offset<group['rows'],'candidate ordinal outside projected row group')
                ids=r['candidate_security_ids']
                ambiguous+=len(ids)>1
                cand_rows+=1
                known=None
                if r['state']=='CANDIDATE_ARY_ARQ':
                    idx=bisect_right(dates,date.fromisoformat(r['k2']))
                    if idx<len(dates):
                        known=close[idx]
                prior_in_file=sum(g['rows'] for g in part['row_groups'][:r['key_rg']])
                lineage=dict(part_id=commit['part_id'],key_source_path=part['key_pin']['path'],
                         key_source_sha256=part['key_pin']['sha256'],key_row_in_rg=offset,
                         key_row_in_file=prior_in_file+offset)
                out=dict(r,**lineage,identity='UNVERIFIED_CANDIDATE_ONLY',
                         candidate_mapping_ambiguous=len(ids)>1,
                         key_only_next_session_close_assumption=known)
                dst.write(json.dumps(out,ensure_ascii=False,separators=(',',':'))+'\n')
                for sid in ids:
                    counts[sid]['total']+=1
                    counts[sid][r['k1'] or 'UNKNOWN_DIMENSION']+=1
                    candidates=evidence[sid]['ticker_candidate_paths']
                    current=next(x for x in candidates if x['ticker']==r['k0'])
                    if 'CURRENT_NATIVE_MASTER_TICKER' in current['evidence']:
                        counts[sid]['current_ticker_hits']+=1
                    else:
                        counts[sid]['only_related_ticker_hits']+=1
                    if len(ids)>1 or set(current['current_master_security_id_claims'])-{sid}:
                        counts[sid]['must_resolve_cross_native_route_hits']+=1
                    for period,anchor in anchors.items():
                        if sid in coverage[period]:
                            tag='UNKNOWN_CONTROL_OR_CLOCK' if known is None else (
                                'KEY_CLOCK_AT_OR_BEFORE_DECISION' if known<=anchor['primary_decision_at']
                                else 'KEY_CLOCK_AFTER_DECISION')
                            coverage[period][sid][tag]+=1
    need(sum(selected_parts.values())==cand_rows,'locator rows')
    return dict(unique_candidates=cand_rows,multi_target_ticker_route_rows=ambiguous,parts=selected_parts,
                by_native_candidate=counts,by_anchor_native_key_only=coverage)

def run():
    need(not OUT.exists(),'one run: retain any existing attempt')
    need(shutil.disk_usage(HERE).free>=8*2**30+16*ARC,'disk reserve')
    OUT.mkdir()
    audit={'pid':os.getpid(),'status':'STARTED','started_at':datetime.now(timezone.utc).isoformat()}
    print(json.dumps(audit),flush=True)
    dump(OUT/'started.json',audit)
    try:
        raw=control(PLAN/'delivery_manifest.json')
        need(sha(raw)==MANIFEST_SHA,'D52 manifest drift')
        files={x['path']:x for x in json.loads(raw)['files']}
        plan=json.loads(control(PLAN/'key_plan.json',files['key_plan.json']))
        pack=control(PLAN/'key_footers.bin',files['key_footers.bin'])
        code('prepare_plan',PLAN/'prepare_plan.py',files['prepare_plan.py'])
        projector=code('_d54_frozen_projector',PLAN/'project_keys.py',files['project_keys.py'])
        pins={Path(x['path']).name:x for x in plan['reference_inputs_for_next_release']}
        need(set(pins)==set(REFS) and len(plan['targets'])==14,'reference and target scope')
        raw=reference(pins['security_master_native.csv'])
        routes,evidence=identity(raw,plan['targets'])
        dump(OUT/'ticker_routes.json',routes)
        dump(OUT/'identity_route_evidence.json',evidence)
        lookup=projector.routing(plan['targets'],routes)

        raw=reference(pins['financial_nonreliance_notices.csv'])
        notices=notice_candidates(raw,plan['targets'],lookup)
        dump(OUT/'notice_candidates.json',notices)

        raw=reference(pins['XNAS_alias_schedule_1971_2026.csv.gz'])
        dates,close=calendar(raw,plan['anchors'])
        (OUT/'XNAS_alias_schedule_1971_2026.csv.gz').write_bytes(raw)
        del raw
        dump(OUT/'reference_checkpoint.json',dict(status='VERIFIED_SCOPED_REFERENCES',source_receipts=REFERENCES,
            files={n:sha((OUT/n).read_bytes()) for n in ('ticker_routes.json','identity_route_evidence.json',
             'notice_candidates.json','XNAS_alias_schedule_1971_2026.csv.gz')}))
        print(json.dumps(dict(stage='REFERENCES_VERIFIED',bytes=sum(r['bytes'] for r in REFERENCES),
                              routes=len(lookup),notices=len(notices['selected']),calendar_sessions=len(dates)),ensure_ascii=False),
              flush=True)
        need(PRIOR_SOURCE_BYTES + sum(r['bytes'] for r in REFERENCES)
             + plan['key_projected_compressed_bytes']<=SOURCE_CAP,'cumulative source projection cap')
        projector.project(plan,pack,routes,OUT/'keys')
        logfile=OUT/'keys/key_io.json'
        log=json.loads(control(logfile))
        need(log['status']=='COMPLETE_KEY_CANDIDATES_ONLY','incomplete key projection')
        span_count=verify_spans(plan,log)
        coverage=locators(plan,routes,evidence,dates,close,log)
        dump(OUT/'candidate_coverage.json',coverage)
        source_bytes=sum(r['bytes'] for r in REFERENCES)+log['bytes']
        need(PRIOR_SOURCE_BYTES+source_bytes<=SOURCE_CAP,'cumulative source cap')
        need(shutil.disk_usage(HERE).free>=8*2**30,'disk reserve after keys')
        audit.update(status='COMPLETE_KEY_AND_REFERENCE_CANDIDATES_ONLY',key_bytes=log['bytes'],
            source_bytes=source_bytes,prior_failed_source_bytes=PRIOR_SOURCE_BYTES,
            cumulative_source_bytes=PRIOR_SOURCE_BYTES+source_bytes,keys=dict(physical_rows=plan['g5_key_rows'],selected=coverage['unique_candidates'],
            candidate_parts=len(coverage['parts']),matched_exact_pages=span_count,
            candidates_multi_id=coverage['multi_target_ticker_route_rows'],states=log['candidate_state_counts']),
            rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            threads=dict(arrow_cpu=projector.pa.cpu_count(),arrow_io=projector.pa.io_thread_count()),
            source_numeric_and_quality_pages_bytes=0)
        need(audit['rss_bytes']<=1<<30,'RSS limit')
        print(json.dumps(audit,ensure_ascii=False),flush=True)
    except BaseException as exc:
        audit.update(status='FAILED_RETAINED',error_type=type(exc).__name__,error=str(exc))
        raise
    finally:
        audit.update(finished_at=datetime.now(timezone.utc).isoformat(),
            references=REFERENCES, control_reads=CONTROL,control_bytes=sum(r['bytes'] for r in CONTROL))
        dump(OUT/'execution.json',audit)

if __name__=='__main__':
    run()
