"""Independent bounded QA of D57 financial-input materialization. No formulas."""
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from zoneinfo import ZoneInfo
import csv
import gzip
import io
import json
import os
import resource
import sys
from time import monotonic
import traceback

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
BOARD=N.parents[1]
D55=N/'D_财报四锚点真实键恢复_v55'
D56=N/'D_财报事实质量页脚补齐_v56'
D57=N/'D_财报四锚点事实质量物化_v57'
ORD='parquet_physical_ordinal'
PINS={D55:'7fa6d69c0540e5be5bad2e9efc5a905a33d55a7819f64933bfda79ee70b5ba23',
      D56:'a7b15a33daee7f15f5b2817d71f4e6df69dd75318ef1fabfd62da69f8a5f3c28',
      D57:'267ef9f97c3aa43182215c0bbda2cf882341e9983e6b3b8cc8399a7df81d55fc'}
CAP=dict(control=32*2**20,local=32*2**20,rss=2**30,output=8*2**20)


def require(condition,name):
    if not condition:
        raise ValueError(name)


def digest(b):
    return sha256(memoryview(b)).hexdigest()


def instant(z):
    t=datetime.fromisoformat(z)
    require(t.tzinfo is not None,'MODEL_CLOCK_NOT_AWARE')
    return t.astimezone(timezone.utc)


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


class Reader:
    def __init__(self):
        self.open_plan={}
        self.reads={}
        self.physical=Counter()
        self.expanded=Counter()
        self.assertions=[]
        self.raw_source_stats=0
        self.previous=Counter()
        for prior in sorted(H.glob('attempt*_result.json')):
            report=json.loads(prior.read_bytes())
            for key in ('physical_input_bytes','expanded_buffer_bytes'):
                self.previous.update(report[key])
        sys.addaudithook(self.audit)

    def audit(self,event,args):
        if event!='open' or not isinstance(args[0],(bytes,str,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0])).resolve()
        if not p.is_relative_to(BOARD):
            return
        if args[2]&(os.O_CREAT|os.O_WRONLY|os.O_RDWR|os.O_TRUNC):
            require(p.is_relative_to(H),'WRITE_OUTSIDE_B58:'+str(p))
            return
        if p.is_relative_to(H):
            return
        require(p in self.open_plan and p not in self.reads,'UNLISTED_OR_REPEAT_OPEN:'+str(p))
        kind,size=self.open_plan[p]
        self.reads[p]=(kind,size)

    def read(self,p,pin,kind='control',hash_member=True):
        p=Path(p).resolve()
        size=p.stat().st_size
        if isinstance(pin,dict):
            require(size==pin['bytes'],'MEMBER_SIZE_DRIFT:'+str(p))
        require(self.previous[kind]+self.physical[kind]+self.expanded[kind]+size<=CAP[kind],'PRE_READ_CAP:'+kind)
        self.open_plan[p]=kind,size
        b=p.read_bytes()
        require(len(b)==size,'MEMBER_TRUNCATED')
        sha=pin['sha256'] if isinstance(pin,dict) else pin
        if hash_member:
            require(digest(b)==sha,'EXACT_MEMBER_SHA_DRIFT:'+str(p))
        self.physical[kind]+=len(b)
        return b

    def charge(self,kind,n):
        self.expanded[kind]+=n
        require(self.previous[kind]+self.physical[kind]+self.expanded[kind]<=CAP[kind] and rss()<=CAP['rss'],'DECODED_RESOURCE_CAP:'+kind)

    def gz(self,p,pin):
        b=self.read(p,pin)
        room=CAP['control']-self.previous['control']-self.physical['control']-self.expanded['control']
        with gzip.GzipFile(fileobj=io.BytesIO(b)) as f:
            plain=f.read(room+1)
        self.charge('control',len(plain))
        return plain

    def table(self,p,pin,kind='parquet',hash_member=True):
        raw=self.read(p,pin,'local',hash_member=hash_member)
        buf=pa.BufferReader(raw)
        if kind=='parquet':
            table=pq.read_table(buf,use_threads=False)
        else:
            require(raw.startswith(b'ARROW1') and raw.endswith(b'ARROW1'),'EXPECTED_ARROW_IPC_FILE_CONTAINER')
            table=pa.ipc.open_file(buf).read_all()
        self.charge('local',table.nbytes)
        return table

    def verify(self,name,value):
        require(value,name)
        self.assertions.append(name)


def manifest(rd,directory):
    p=directory/'delivery_manifest.json'
    result=json.loads(rd.read(p,PINS[directory]))
    return {Path(r['path']):r for r in result['files']}


def by_ordinal(rows):
    index={r[ORD]:r for r in rows}
    require(len(index)==len(rows),'DUPLICATE_PQ_ORDINAL')
    return index


def check_ranges(rd,plan,ledger,locators):
    base=Path(plan['g5_root'])
    side=defaultdict(set)
    parts=defaultdict(dict)
    expected_pages=Counter()
    expected_groups={}
    expected_footers={}
    counts_by_role=Counter()
    columns_by_role=Counter()
    total_by_role=Counter()
    for file in plan['files']:
        role=file['kind']
        pid=file['part_id']
        pin=file['source_pin']
        relative=pin['path']
        p=base/relative
        require(p.resolve()==p and p.is_relative_to(base) and p.name==role+'.parquet' and p.parent.name==pid,'SOURCE_ROLE_PATH')
        require(role in {'facts','quality'} and role not in parts[pid] and file['columns']==plan['role_columns'][role],
                'EXACT_SOURCE_ROLE_AND_FIELD_PROJECTION')
        parts[pid][role]=file
        st=p.stat()
        rd.raw_source_stats+=1
        require((st.st_size,st.st_mtime_ns)==(pin['bytes'],pin['mtime_ns']),'CURRENT_SOURCE_STAT_DRIFT:'+relative)
        ref=file['footer_reference']
        if 'member' not in ref:
            expected_footers[relative]=(ref['offset_to_footer'],8+ref['footer_body_bytes'])
        source_ordinals=set()
        physical_ranges=[]
        for g in file['groups']:
            group=(relative,role,g['row_group'])
            require(group not in expected_groups and type(g['row_group']) is int and len(g['spans_by_column'])==len(file['columns']),
                    'UNIQUE_PROJECTED_GROUP_OR_COLUMN_COUNT')
            ids=g['selected_ordinals']
            require(ids and len(ids)==len(set(ids)) and not side[role].intersection(ids)
                    and all(g['ordinal_min']<=o<=g['ordinal_max'] and locators[o]['part_id']==pid for o in ids),
                    'EXACT_D55_LOCATOR_AND_SOURCE_RANGE')
            expected_groups[group]=(g['rows'],len(ids))
            source_ordinals.update(ids)
            side[role].update(ids)
            counts_by_role[role]+=g['rows']
            csum=0
            for column,(off,size,_) in zip(file['columns'],g['spans_by_column'],strict=True):
                require(4<=off<off+size<=pin['bytes']-8,'COLUMN_RANGE_OUTSIDE_FILE')
                k=group+(off,size)
                expected_pages[k]+=1
                physical_ranges.append((off,off+size))
                columns_by_role[role,column]+=1
                total_by_role[role]+=size
                csum+=size
            require(csum==g['compressed_bytes'],'PLANNED_RG_COMPRESSED_SUM')
        sorted_ranges=sorted(physical_ranges)
        require(all(b[0]>=a[1] for a,b in zip(sorted_ranges,sorted_ranges[1:])),'OVERLAPPING_SOURCE_RANGES')
        require(len(source_ordinals)==file['required_ordinal_count'],'PLANNED_FILE_ORDINAL_TOTAL')
    rd.verify('D56_all_350_current_source_stats_and_175_role_pairs',
        rd.raw_source_stats==350 and len(parts)==175 and all(set(x)=={'facts','quality'} for x in parts.values()))
    rd.verify('D56_both_role_ordinal_sets_equal_D55',side['facts']==side['quality']==set(locators) and len(locators)==722)
    actual_pages=Counter(map(tuple,ledger['pages']))
    rd.verify('D57_exact_role_rg_column_ranges_once_each',
        actual_pages==expected_pages and len(actual_pages)==42_713 and all(x==1 for x in expected_pages.values()))
    actual_groups={tuple(g[:3]):tuple(g[3:]) for g in ledger['decoded_groups']}
    rd.verify('D57_exact_706_RG_decode_and_filter_counts',
        actual_groups==expected_groups and len(actual_groups)==len(ledger['decoded_groups'])==706
        and counts_by_role=={'facts':2_513_472,'quality':2_513_472})
    actual_footers={f[0]:tuple(f[1:3]) for f in ledger['footer_reads']}
    rd.verify('49_fresh_footer_spans_and_301_cached_footer_routes',
        actual_footers==expected_footers and len(actual_footers)==len(ledger['footer_reads'])==49
        and all(len(f[3])==64 for f in ledger['footer_reads']) and sum(n for _,n in actual_footers.values())==4_123_266)
    total=sum(total_by_role.values())
    rd.verify('total_recorded_source_body_matches_approved_cap_and_plan',
        total==731_211_952==plan['expected_numeric_quality_column_pages_bytes'])
    return parts,dict(files=350,groups=len(actual_groups),source_body_bytes=total,
        decoded_source_rows_by_role=dict(counts_by_role),recorded_ranges=len(actual_pages),
        ranges_by_role_column={':'.join(k):v for k,v in sorted(columns_by_role.items())},
        body_bytes_by_role=dict(total_by_role),actual_source_reopens=0)


def verify_commit_pairs(rd,m57,parts,base,facts,quality,locators):
    by_part=defaultdict(set)
    for o,loc in locators.items():
        by_part[loc['part_id']].add(o)
    source_counts=Counter()
    final={'facts':facts,'quality':quality}
    final_seen={x:set() for x in final}
    commitdir=base/'committed'
    for p in sorted(parts):
        cpath=commitdir/(p+'.json')
        c=json.loads(rd.read(cpath,m57[cpath],'local',hash_member=False))
        want=sorted(by_part[p])
        require(c['part_id']==p and c['ordinals']==want,'D57_ATOMIC_COMMIT_PART_MEMBERSHIP')
        for role,target in final.items():
            path=commitdir/(p+'_'+role+'.arrow')
            cp=c[role]
            # The controller has already checked the full 542-member archive. Here
            # compare the two manifests and independently decode each actual IPC.
            require(cp['file']==path.name and cp['bytes']==m57[path]['bytes']
                    and cp['sha256']==m57[path]['sha256'],'IPC_COMMIT_D57_MEMBER_BINDING')
            t=rd.table(path,m57[path],kind='ipc',hash_member=False)
            require(t[ORD].to_pylist()==want and not final_seen[role].intersection(want),'IPC_ORDINAL_MEMBERSHIP')
            ix=pc.index_in(t[ORD],value_set=target[ORD].combine_chunks())
            require(ix.null_count==0 and t.equals(target.take(ix),check_metadata=True),'IPC_TO_FINAL_PARQUET_NATIVE_VALUE_OR_TYPE_DRIFT')
            final_seen[role].update(want)
            source_counts[role]+=t.num_rows*t.num_columns
    rd.verify('175_atomic_IPC_pairs_and_all_values_match_final',
              final_seen['facts']==final_seen['quality']==set(locators) and source_counts=={'facts':33212,'quality':54150})
    return dict(parts=len(parts),compared_cells_by_role=dict(source_counts),committed_IPC_rehashed=False)


def verify_local(rd,plan,fq,quality,times,recs,locs,identity,notices,calendar,coverage):
    cols=plan['role_columns']['facts']
    base_columns={'ticker','dimension','calendardate','date','reportperiod','fiscalperiod','lastupdated',ORD,
                 'source_row_group','source_row_offset','native_security_id','native_key_state','row_issue_mask',
                 'revision_state','history_use_restriction','public_date'}
    numeric=set(cols)-base_columns
    dec=pa.decimal256(76,18)
    rd.verify('exact_fact_and_quality_schemas_numeric_decimal256_unscaled',len(numeric)==30 and fq.column_names==cols
        and quality.column_names==plan['role_columns']['quality']
        and all(fq.schema.field(f).type==dec for f in numeric)
        and fq.schema.field(ORD).type==quality.schema.field(ORD).type==pa.int64())
    ords=fq[ORD].to_pylist()
    rd.verify('all_722_ordinal_axes_exact_unique_order',
        ords==quality[ORD].to_pylist()==times[ORD].to_pylist()==sorted(recs)==sorted(locs) and len(ords)==len(set(ords))==722)
    fd=by_ordinal(fq.to_pylist())
    qd=by_ordinal(quality.to_pylist())
    clocks=by_ordinal(times.to_pylist())
    expected_null=Counter()
    mapped=Counter()
    mismatch=Counter()
    dimensions=Counter()
    vintage=defaultdict(set)
    per_field={}
    for name in sorted(numeric):
        f=fq[name].to_pylist()
        flags=quality[name].to_pylist()
        domain=quality['domain__'+name].to_pylist()
        counts=Counter()
        for value,flag,bitmask in zip(f,flags,domain,strict=True):
            require(type(flag) is int and type(bitmask) is int and bitmask>=0,'TYPED_PARSE_DOMAIN')
            counts['null' if value is None else 'decimal']+=1
            if value is None:
                require(flag!=0,'SOURCE_NULL_REPORTED_VALID_PARSE')
                counts['nonnull_parse_status']+=1
            else:
                require(isinstance(value,Decimal) and value.is_finite() and value.as_tuple().exponent==-18
                        and flag==0,'NATIVE_DECIMAL_PRECISION_OR_PARSE_STATE')
            if bitmask:
                counts['domain_nonzero']+=1
        expected_null.update(counts)
        per_field[name]=dict(counts)
    rd.verify('all_21660_numeric_cells_quality_and_scale_consistent',
        expected_null=={'null':511,'decimal':21149,'nonnull_parse_status':511})
    covered=defaultdict(list)
    calendar_days={date.fromisoformat(row['session_date']):instant(row['close']) for row in calendar}
    sessions=sorted(calendar_days)
    require(len(sessions)==len(calendar),'CALENDAR_UNIQUE_SESSION_DATE')
    distinct_filing=sorted({r['date'] for r in fd.values()})
    # Sweep candidate filing dates and the calendar once. Equality does not qualify.
    it=iter(sessions)
    cursor=next(it,None)
    after={}
    for day in distinct_filing:
        while cursor is not None and cursor<=day:
            cursor=next(it,None)
        require(cursor is not None,'CALENDAR_END_BEFORE_FILING')
        after[day]=calendar_days[cursor]
    notice_count=0
    source_row_locs=set()
    for x in ords:
        f,q,c,l,r=fd[x],qd[x],clocks[x],locs[x],recs[x]
        keys=(f['ticker'],f['dimension'],f['date'].isoformat(),f['reportperiod'].isoformat())
        require(keys==tuple(l[k] for k in ('k0','k1','k2','k3')) and r['source_key_locator']==l
                and r['source_key_context_equal'] is True and l['state']=='CANDIDATE_ARY_ARQ',
                'D55_SOURCE_LEXEMES_AND_PERSISTED_LOCATOR:'+str(x))
        require(type(f['source_row_group']) is int and type(f['source_row_offset']) is int
                and f['source_row_group']>=0 and f['source_row_offset']>=0,'INVALID_SOURCE_PHYSICAL_LOCATOR')
        source_row_locs.add((f['source_row_group'],f['source_row_offset']))
        require(l['key_source_path'].endswith('/'+l['part_id']+'/keys.parquet')
                 and len(l['key_source_sha256'])==64 and 0<=l['key_row_in_rg']<=l['key_row_in_file'],'D55_SCOPED_KEY_LOCATOR_FORM')
        pd=f['public_date']
        require(f['revision_state']=='AR' and f['history_use_restriction']==0 and f['dimension'] in ('ARY','ARQ')
                and pd==f['date'] and pd>=f['reportperiod'] and all(q[k]==q['domain__'+k]==0 for k in ('date','dimension','reportperiod')),
                'AR_FILING_ROLE_AND_REQUIRED_KEY_QUALITY')
        require(c['actual_published_at'] is None and c['actual_available_at'] is None
                and r['actual_published_at'] is None and r['actual_available_at'] is None,'OBSERVED_PUBLICATION_MUST_REMAIN_UNKNOWN')
        at=after[pd]
        require(c['research_assumed_available_at']==at==instant(r['research_assumed_available_at'])
                ==instant(l['key_only_next_session_close_assumption'])
                and r['availability_model_status']==c['availability_model_status']=='AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION'
                and pd.isoformat()==r['source_ar_public_date'],'INDEPENDENT_STRICT_NEXT_SESSION_MODEL')
        dimensions[f['dimension']]+=1
        vintage[f['ticker'],f['dimension'],f['reportperiod']].add(pd)
        require(type(f['native_security_id']) is int and f['native_key_state']=='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',
                'EXACT_FACT_NATIVE_CLASS_STATE')
        decoded='SHARADAR:'+str(f['native_security_id'])
        require(r['decoded_native_id']==decoded and r['native_key_state']==f['native_key_state'] and r['ticker']==f['ticker'],'IDENTITY_RECORD_FACT_DRIFT')
        ask=l['candidate_security_ids']
        rs={one['requested_native_id']:one for one in r['candidate_native_states']}
        require(len(ask)==1 and not l['candidate_mapping_ambiguous'] and set(ask)==set(rs) and len(rs)==len(r['candidate_native_states']),
                'D55_CANDIDATE_NAMESPACE_DRIFT')
        for wanted in ask:
            actual=rs[wanted]
            snapshot=[m for m in identity[wanted]['master_rows'] if m['current_ticker']==f['ticker']]
            current=snapshot[0] if len(snapshot)==1 else None
            direct=wanted==decoded
            state='DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY' if direct else 'HELD_DECODED_NATIVE_DIFFERS'
            require((not direct or current is not None) and actual['relation_state']==state
                    and actual['identical_decoded_native'] is direct and actual['historical_currency_and_identity_proven'] is False
                    and actual['current_snapshot_ticker_match']==bool(current),'NO_SILENT_NATIVE_OR_CURRENCY_BRIDGE')
            require(actual['snapshot_currency']==(current['currency_snapshot'] if current else None)
                    and actual['snapshot_cik_candidate']==(current['cik_candidate'] if current else None)
                    and actual['snapshot_identity_source_record']==(current['csv_record_number'] if current else None),
                    'SNAPSHOT_CURRENCY_CIK_OR_LOCATOR_DRIFT')
            mapped[state]+=1
            if not direct:
                mismatch[wanted,decoded]+=1
            covered[wanted].append((at,direct))
        expected_notes={n['source_csv_record_number'] for n in notices if n['snapshot_notice_native_id']==decoded
                        or set(n['candidate_security_ids']).intersection(ask)}
        require(set(r['notice_candidate_source_record_numbers'])==expected_notes and not r['notice_scope_resolved'],
                'NOTICE_EVIDENCE_CHANGED_OR_WRONGLY_CLEARED')
        notice_count+=bool(expected_notes)
    rd.verify('physical_origin_locators_unique_and_all_source_key_lexemes_unchanged',len(source_row_locs)==722)
    rd.verify('all_722_AR_vintages_preserved',dimensions==dict(ARY=149,ARQ=573) and sum(len(v)>1 for v in vintage.values())==23)
    rd.verify('all_722_actual_clocks_null_and_strict_next_model_matches',len(after)==len(distinct_filing))
    rd.verify('609_direct_113_held_and_no_historical_currency_guesses',
              mapped=={'DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY':609,'HELD_DECODED_NATIVE_DIFFERS':113}
              and mismatch=={('SHARADAR:104909','SHARADAR:190136'):5,('SHARADAR:114116','SHARADAR:199050'):108})
    rd.verify('121_notice_candidate_rows_remain_unresolved',notice_count==121)
    return dict(rows=722,numeric_fields=len(numeric),numeric_quality_total=dict(expected_null),numeric_quality_by_field=per_field,
                dimensions=dict(dimensions),multi_vintage_report_keys=sum(len(v)>1 for v in vintage.values()),
                actual_published_nonnull=0,actual_available_nonnull=0,next_session_model_recomputed=722,
                identity_status=dict(mapped),held_pairs={a+'->'+b:c for (a,b),c in mismatch.items()},
                notice_unresolved_rows=notice_count,
                known_201801_related_114116=dict(eligible_key_candidates=sum(t<=instant('2018-02-01T21:00:00+00:00') for t,_ in covered['SHARADAR:114116']),
                     eligible_direct_native=sum(t<=instant('2018-02-01T21:00:00+00:00') and direct for t,direct in covered['SHARADAR:114116'])))


def main():
    t=monotonic()
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    rd=Reader()
    try:
        m55,m56,m57=(manifest(rd,k) for k in (D55,D56,D57))
        rd.verify('D57_freeze_542_member_registry_reused',len(m57)==542)
        bound=D56/'complete_numeric_readset.json'
        plan=json.loads(rd.read(bound,m56[bound]))
        base=D57/'run_v1'
        d55run=D55/'run_v2'
        def small(name):
            p=d55run/name
            return rd.read(p,m55[p])
        locs=by_ordinal([json.loads(l) for l in small('candidate_locators.ndjson').splitlines()])
        cover=json.loads(small('candidate_coverage.json'))
        rd.verify('D55_722_scoped_filtered_candidates_not_original_keys',len(locs)==cover['unique_candidates']==722)
        sp=base/'exact_source_ledger.json.gz'
        ledger=json.loads(rd.gz(sp,m57[sp]))
        parts,range_summary=check_ranges(rd,plan,ledger,locs)
        fq,quality,times=(rd.table(base/name,m57[base/name]) for name in
            ('candidate_facts.parquet','candidate_field_quality.parquet','candidate_clock.parquet'))
        ip=base/'identity_clock_notice.ndjson'
        recs=by_ordinal([json.loads(row) for row in rd.read(ip,m57[ip],'local').splitlines()])
        calname='XNAS_alias_schedule_1971_2026.csv.gz'
        calfile=d55run/calname
        for name in (calname,'identity_route_evidence.json','notice_candidates.json'):
            rd.verify('D56_D55_SCOPED_REFERENCE_MATCH:'+name,plan['scoped_reference_inputs'][name]==m55[d55run/name])
        calendar=list(csv.DictReader(io.StringIO(rd.gz(calfile,m55[calfile]).decode('utf-8-sig'))))
        identity=json.loads(small('identity_route_evidence.json'))
        notices=json.loads(small('notice_candidates.json'))['selected']
        local=verify_local(rd,plan,fq,quality,times,recs,locs,identity,notices,calendar,cover)
        rd.verify('sample_no_native_substitution_114116_at_201801',
            local['known_201801_related_114116']=={'eligible_key_candidates':99,'eligible_direct_native':0})
        ipc=verify_commit_pairs(rd,m57,parts,base,fq,quality,locs)
        result=dict(status='PASS_INDEPENDENT_D57_SCOPED_INPUT_QA',range_summary=range_summary,local_semantics=local,atomic_commit=ipc)
    except BaseException:
        result=dict(status='FAILED',error=traceback.format_exc())
    result.update(pid=os.getpid(),execution_wall_seconds=monotonic()-t,peak_rss_bytes=rss(),
        time=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),assertions=rd.assertions,
        physical_input_bytes=dict(rd.physical),expanded_buffer_bytes=dict(rd.expanded),
        cumulative_budgeted_bytes=dict(rd.previous+rd.physical+rd.expanded),
        local_reads=len(rd.reads),original_source_body_opens=0,original_key_opens=0,full_reference_reads=0,factor_runs=0,labels=0,effect_tests=0)
    target=H/'qa_result.json'
    data=(json.dumps(result,ensure_ascii=False,indent=2)+'\n').encode()
    require(len(data)<CAP['output'],'QA_REPORT_CAP')
    with target.open('xb') as f:
        f.write(data)
    print(json.dumps({k:result[k] for k in ('status','pid','execution_wall_seconds','peak_rss_bytes','physical_input_bytes','expanded_buffer_bytes')},ensure_ascii=False))
    if result['status']=='FAILED':
        raise SystemExit(result['error'])


if __name__=='__main__':
    main()
