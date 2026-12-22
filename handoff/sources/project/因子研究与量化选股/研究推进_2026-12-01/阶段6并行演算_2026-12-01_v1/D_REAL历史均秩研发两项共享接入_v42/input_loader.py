"""One-buffer accepted D22 readset loader. No original finance/quote reader or old run import."""
from pathlib import Path
from collections import defaultdict,Counter
from datetime import date
import json,hashlib,io,gzip,importlib.util,sys,gc
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;BASE=H.parent;V22=BASE/'D_收入研发共享输入_v22'

def load_index_module():
    paths=sys.path[:];names=['active_input','asof_input'];old={n:sys.modules.pop(n,None)for n in names}
    try:
        p=BASE/'D_收入研发真实计算runner_v24/prepared_index.py';s=importlib.util.spec_from_file_location('_D42_ACCEPTED_INDEX',p);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m);return m
    finally:
        sys.path[:]=paths
        for n,v in old.items():
            if v is None:sys.modules.pop(n,None)
            else:sys.modules[n]=v

class Inputs:
    def __init__(self,plan,progress):
        self.plan=plan;self.progress=progress;self.files={x['path']:x for x in plan['readset']};self.reads=json.loads((H/'preflight_payload_ledger.json').read_text())['original_reads'];self.bytes=sum(v['bytes']for v in self.reads.values());self.schemas={}
    def read(self,f):
        p=Path(f['path']);s=p.stat()
        if (s.st_size,s.st_mtime_ns)!=(f['bytes'],f['mtime_ns']):raise ValueError('ACCEPTED_PAYLOAD_STAT_DRIFT')
        owned=None
        if f['kind']=='coverage':
            owned=Path(json.loads((H/'coverage_schema.json').read_text())['owned_buffer']);assert str(p)in self.reads
        elif str(p)in self.reads:raise ValueError('NO_REOPEN_PAYLOAD')
        q=owned or p;buf=q.read_bytes();self.bytes+=len(buf)
        if self.bytes>self.plan['budgets']['payload_read_cap']:raise ValueError('PAYLOAD32MIB')
        digest=hashlib.sha256(buf).hexdigest()
        if len(buf)!=f['bytes']or f['sha256']and digest!=f['sha256']:raise ValueError('ACCEPTED_PAYLOAD_HASH_DRIFT')
        self.reads[str(q)]=dict(bytes=len(buf),sha256=digest,opens=1,kind=f['kind'],source=str(p))
        if f['kind']in ['facts','quality','qualification','identity_overlay','coverage']:
            table=pq.read_table(pa.BufferReader(buf),use_threads=False);self.schemas.setdefault(f['kind'],str(table.schema));return table
        return buf
    def prepare(self):
        kinds=defaultdict(list)
        for f in self.plan['readset']:kinds[f['kind']].append(f)
        source_receipt=json.loads((V22/'read_receipt.json').read_text())
        if source_receipt['status']!='COMPLETE_SHARED_INPUT_WAIT_INDEPENDENT_INPUT_ACCEPTANCE':raise ValueError('FULL_SOURCE_INPUT_RECEIPT_REQUIRED')
        for key,n in [('facts_physical_rows',3240442),('quality_physical_rows',3240442),('fact_RGs',528),('quality_RGs',528),('fact_opens',177),('quality_opens',177)]:
            if source_receipt['counters'][key]!=n:raise ValueError('ACCEPTED_FULL_SOURCE_PASS_NOT_PARTIAL')
        self.index_module=load_index_module()
        overlay={x['parquet_physical_ordinal']:x for x in self.read(kinds['identity_overlay'][0]).to_pylist()}
        qualification=self.read(kinds['qualification'][0]);presence=self.read(kinds['coverage'][0])
        expected=set(['score_month','security_id','eligible','eligibility_unknown','has_any_selected_ARY_history_final_cache_NOT_ASOF_PROOF','input_history_reason'])
        if set(presence.column_names)!=expected:raise ValueError('COVERAGE_SCHEMA_SEMANTICS_NOT_BOUND')
        qmap={};ids_cache={};members=defaultdict(set);knowns={};observed=defaultdict(Counter);covered_ids=set();self.qualification_conditions=defaultdict(dict)
        for batch in qualification.to_batches(max_chunksize=4096):
            for rr in batch.to_pylist():
                sid=ids_cache.setdefault(rr['security_id'],rr['security_id']);m=int(rr['score_month']);key=(m,sid)
                if key in qmap:raise ValueError('DUPLICATE_QUALIFICATION_KEY')
                eligible=bool(rr['eligible']);unknown=bool(rr['eligibility_unknown']);qmap[key]=(eligible,unknown)
                observed[m]['all_reference_keys']+=1;observed[m]['eligible']+=eligible;observed[m]['unknown']+=unknown;observed[m]['paired_eligible']+=bool(eligible and rr['venue_has_paired_history_events'])
                known=rr['eligibility_asof_utc'];knowns[m]=max(knowns.get(m,known),known)
                if eligible:members[m].add(sid)
                if eligible or unknown:
                    covered_ids.add(sid);self.qualification_conditions[m][sid]=dict(eligible=eligible,unknown=unknown,paired_history=bool(rr['venue_has_paired_history_events']),reason=rr['eligibility_reason'])
        flags={};self.presence_reasons={}
        for batch in presence.to_batches(max_chunksize=4096):
            for rr in batch.to_pylist():
                sid=ids_cache.setdefault(rr['security_id'],rr['security_id']);key=(int(rr['score_month']),sid)
                pair=qmap.pop(key,None)
                if pair is None or pair!=(bool(rr['eligible']),bool(rr['eligibility_unknown'])):raise ValueError('PRESENCE_KEY_OR_QUALIFICATION_CONTRADICTION')
                flags.setdefault(sid,set()).add(bool(rr['has_any_selected_ARY_history_final_cache_NOT_ASOF_PROOF']))
                if sid in covered_ids:self.presence_reasons[sid]=rr['input_history_reason']
        if qmap:raise ValueError('INCOMPLETE_PRESENCE_REFERENCE_KEYS')
        self.coverage_schema=str(presence.schema)
        del qualification,presence,qmap,ids_cache
        expected_pool=json.loads((V22/'active_qualification_pool.json').read_text());months={int(k):v for k,v in expected_pool['months'].items()};self.pool_accounting={}
        for m,c in months.items():
            if any(observed[m][k]!=c[k]for k in ['all_reference_keys','eligible','unknown','paired_eligible']):raise ValueError('ACCEPTED_POOL_COUNTS_CHANGED')
            self.pool_accounting[m]=dict(observed[m])
        raw=defaultdict(list);quality={};unresolved=[];seen=set();mapped=set();by_part={};control_counts=Counter()
        facts={Path(f['path']).stem:f for f in kinds['facts']};qs={Path(f['path']).stem:f for f in kinds['quality']}
        if set(facts)!=set(qs)or len(facts)!=177:raise ValueError('EXACT_177_PAIRS')
        for number,stem in enumerate(sorted(facts),1):
            ft=self.read(facts[stem]);qt=self.read(qs[stem]);fr=ft.to_pylist();qr=qt.to_pylist();ords=[r['parquet_physical_ordinal']for r in fr]
            if ords!=[q['parquet_physical_ordinal']for q in qr]or len(set(ords))!=len(ords)or seen&set(ords):raise ValueError('ORDINAL_IDENTITY_QA_PAIR_MISMATCH')
            for field in ['revenue','revenueusd','rnd']:
                if str(ft.schema.field(field).type)!='decimal256(76, 18)':raise ValueError('EXACT_DECIMAL256_INPUT_REQUIRED')
            for r,q in zip(fr,qr):
                ordinal=r['parquet_physical_ordinal'];ov=overlay[ordinal]
                if ov['identity_resolution_original']!=r['identity_resolution']:raise ValueError('IDENTITY_OVERLAY_ORIGINAL_MISMATCH')
                r['identity_resolution']=ov['identity_resolution_active'];quality[ordinal]=q
                if r['dimension']!='ARY':raise ValueError('ONLY_ACCEPTED_ARY')
                for f in ['revenue','revenueusd','rnd']:
                    control_counts[f+':'+str(q[f])+':'+str(q['domain__'+f])]+=1
                if r['identity_resolution']!='DIRECT_UNIQUE_NATIVE_TICKER':
                    unresolved.append(dict(ordinal=ordinal,ticker=r['ticker'],resolved_security_id=r['resolved_security_id'],native_security_id=r['native_security_id'],reason=r['identity_resolution']));continue
                sid=r['resolved_security_id']
                if type(r['native_security_id'])is not int or sid!='SHARADAR:'+str(r['native_security_id']):raise ValueError('DIRECT_NATIVE_TYPED_ID_PROOF_FAILED')
                raw[sid].append(r);mapped.add(sid)
            seen.update(ords);by_part[stem]=len(fr);del ft,qt,fr,qr
            if number%30==0:self.progress(stage='READING_ACCEPTED_CACHE',part=number,rows=len(seen),payload_bytes=self.bytes)
        if len(seen)!=50872 or len(overlay)!=50872 or len(unresolved)!=52:raise ValueError('ACCEPTED_CACHE_SCOPE_COUNTS_CHANGED')
        # Both metadata and actual whitelist coverage are required; presence flag alone is NOT an asof certificate.
        self.coverage={}
        unresolved_native_hints={('SHARADAR:'+str(r['native_security_id']))for r in unresolved if type(r['native_security_id'])is int and r['native_security_id']>0}
        for sid in covered_ids:
            if len(flags.get(sid,set()))!=1:raise ValueError('SOURCE_PRESENCE_NOT_STATIC_CACHE_FLAG')
            has=next(iter(flags[sid]))
            if has!=(sid in mapped):raise ValueError('ACCEPTED_FINAL_CACHE_PRESENCE_MISMATCH')
            self.coverage[sid]=dict(state='CONFIRMED_NATIVE_NONEMPTY_FULL_PROJECTION'if has else'CONFIRMED_SOURCE_ABSENCE',evidence='D22AcceptedFullSource177Pairs+Actual50872OrdinalQA+ActiveIdentity+378936ReferencePresence',not_asof_proof=True,rows=len(raw.get(sid,[])),source_presence_flag=has,coverage_input='reference_key_input_presence.parquet',coverage_id=sid,presence_reason=self.presence_reasons[sid],full_projection_parts=len(facts),source_scope='accepted D22 fullARY projected native-reference union, dates/reportends<=20201231; not global issuer/source equivalence',ordinals_sha256=hashlib.sha256(','.join(str(r['parquet_physical_ordinal'])for r in raw.get(sid,[])).encode()).hexdigest())
            if sid in unresolved_native_hints:self.coverage[sid].update(state='UNRESOLVED_CONTEXT',reason='UNRESOLVED_INPUT_WITH_POSSIBLE_NATIVE_ID_NOT_BRIDGED')
        # Reconstruct only the already-accepted direct context subset. No12.67MB security-master body read.
        master_rows=[]
        for sid,rows in raw.items():
            identities={(r['ticker'],r['currency_snapshot'])for r in rows}
            if len(identities)!=1:
                self.coverage[sid]['state']='UNRESOLVED_CONTEXT';self.coverage[sid]['reason']='NONUNIQUE_ACCEPTED_FINANCIAL_CONTEXT';continue
            ticker,currency=next(iter(identities));master_rows.append(dict(ticker=ticker,security_id=sid,currency=currency or''))
        master=pd.DataFrame(master_rows);raw={sid:rows for sid,rows in raw.items()if self.coverage[sid]['state']!='UNRESOLVED_CONTEXT'}
        notices=pd.read_csv(io.BytesIO(self.read(kinds['necessary_nonreliance_control_overlay'][0])),dtype=str,keep_default_na=False)
        sessions=pd.read_csv(io.BytesIO(self.read(kinds['necessary_public_availability_calendar'][0])),compression='gzip',usecols=['session_date','close']).rename(columns={'close':'close_at'})
        self.sessions=sessions;self.notices=notices
        inv=json.loads((BASE/'A_真实供给接口复用准备_v44/data_family_inventory.json').read_text())
        def family(x):
            if isinstance(x,dict):
                if 'HISTORICAL_FINANCE2'in x:return x['HISTORICAL_FINANCE2']
                for v in x.values():
                    f=family(v)
                    if f:return f
            if isinstance(x,list):
                for v in x:
                    f=family(v)
                    if f:return f
        cards={r['source_field']:r for r in family(inv)['exact_field_contracts']}
        for field,c in cards.items():
            if c['Arrow_type']!='decimal256(76, 18)'or c['consumer_scale_power10']!=0:raise ValueError('UNIT_VERSION_DRIFT')
        # Verify relevant calendar against accepted cached native filing clocks without another source read.
        dates=sorted({str(r['date'])for rows in raw.values()for r in rows if r['date']is not None});ats=self.index_module.asof_input.kernel.available_after(pd.Series(dates),sessions);clockmap=dict(zip(dates,ats));compared=0
        for rows in raw.values():
            for r in rows:
                expected=r['native_assumed_available_at']
                if expected is not None and r['date']is not None:
                    if pd.Timestamp(expected)!=pd.Timestamp(clockmap[str(r['date'])]):raise ValueError('ACCEPTED_NATIVE_CALENDAR_CLOCK_MISMATCH')
                    compared+=1
        self.clock_comparisons=compared
        self.progress(stage='NORMALIZING_ACCEPTED_NATIVE_FACTS',entities=len(raw),rows=sum(map(len,raw.values())),payload_bytes=self.bytes)
        self.index=self.index_module.PreparedIndex(raw,quality,master,sessions,notices,cards,'2021-01-04T21:00:00+00:00',lambda entities,rows:self.progress(stage='NORMALIZING',entities=entities,rows=rows))
        raw.clear();del quality,master;gc.collect()
        days=sessions.session_date.astype(str).tolist();closes=pd.to_datetime(sessions.close_at,utc=True).tolist();import bisect,calendar
        self.snapshots={};self.clocks={}
        for label in months:
            y,mo=divmod(label,100);end='%04d-%02d-%02d'%(y,mo,calendar.monthrange(y,mo)[1]);ix=bisect.bisect_right(days,end);at=closes[ix].isoformat();m=y*12+mo-1
            known=pd.Timestamp(knowns[label]).isoformat()
            self.snapshots[m]=dict(period_id=str(label),model_at=at,asof_at=at,pool=dict(members=sorted(members[label],key=lambda s:int(s.split(':')[1])),complete=observed[label]['all_reference_keys']==months[label]['all_reference_keys'],known_at=known));self.clocks[label]=at
        self.target=self.snapshots[2020*12+11]['pool']['members'];self.unresolved=unresolved;self.quality_counts=dict(control_counts)
        self.parts=by_part
        return self
