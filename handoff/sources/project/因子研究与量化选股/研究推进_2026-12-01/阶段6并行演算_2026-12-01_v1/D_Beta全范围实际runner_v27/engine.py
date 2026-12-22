"""One projection, shared month spool, then adopted tail/Beta mathematics."""
from pathlib import Path
from collections import Counter
import json,sys,math
import pyarrow as pa,pyarrow.parquet as pq
from support import Spool,atomic_json,sha,Counted,Meter,check_stat,chunk_overlap,N,SpoolReader
from runtime import Limit,RecoveryHold

def source_ref(p,g):return {'path':p['path'],'bytes':p['bytes'],'mtime_ns':p['mtime_ns'],'accepted_sha256':p['existing_checksum'],'columns':p['columns'],'RG':g}
def verify_committed(folder):
    r=json.loads((folder/'receipt.json').read_text())
    for f in r['files']:
        path=folder/f['name']
        if path.stat().st_size!=f['bytes']or sha(path)!=f['sha256']:raise RecoveryHold('COMMITTED_SPOOL_HASH_DRIFT')
    return r

def project(plan,root,c,io,memory,boundary,hook=lambda *_:None):
    store=Spool(root/'spool');results=[]
    # Source per-file includes footer/prefetch, never wholefile SHA.
    meter=Meter(c['io_caps']['source'],{str(p['bucket']):16777216 for p in plan})
    for p in plan:
        check_stat(p)
        for g in p['row_groups']:
            key=f'daily_{p["bucket"]}_{g["row_group"]}';ref=source_ref(p,g);folder=root/'spool'/key
            if key in boundary.completed:
                old=store.existing(key,ref)
                if old is None:raise RecoveryHold('CHECKPOINT_WITHOUT_COMMITTED_RG')
                results.append(dict(key=key,**old['details']));continue
            if not boundary.begin(key):raise RecoveryHold('STAGE_STATE')
            stage=store.begin(key,ref);hook('after_begin',key);start=meter.total;eventstart=len(meter.events);io.stage='source_projection'
            with Counted(p['path'],meter,str(p['bucket']))as f:
                pf=pq.ParquetFile(f,pre_buffer=False);t=pf.read_row_group(g['row_group'],columns=p['columns'],use_threads=False)
            if t.column_names!=p['columns']or t.num_rows!=g['rows']or {f.name:str(f.type)for f in t.schema}!=p['schema']:raise Limit('SOURCE_SCHEMA_OR_ROWCOUNT_DRIFT')
            memory.sample(key,t);hook('after_source_read',key)
            sourceids=sorted(set(v for v in t['permaticker'].to_pylist()if type(v)is int));months={}
            for i,d in enumerate(t['date'].to_pylist()):months.setdefault(d.strftime('%Y-%m')if d else'__UNKNOWN_MONTH__',[]).append(i)
            t=t.append_column('v16_file_ordinal',pa.array(range(g['file_row_start'],g['file_row_start']+t.num_rows),type=pa.uint64()))
            io.stage='spool_write_hash';parts=[]
            with (stage/'data.parquet').open('wb')as f:
                # No duplicated policy strings/bucket column. Sourcebucket is in
                # per-file receipt; original6 columns+uint64 ordinal retained.
                with pq.ParquetWriter(f,t.schema,compression='zstd',write_statistics=False,column_encoding={'v16_file_ordinal':'DELTA_BINARY_PACKED'},use_dictionary=['permaticker','date','return_status','field_issue_mask','assumed_available_at'])as w:
                    for rg,(month,indices)in enumerate(sorted(months.items())):
                        sub=t.take(pa.array(indices,type=pa.int64()));memory.sample('spool_slice',sub);w.write_table(sub,row_group_size=len(indices));parts.append({'month':month,'row_group':rg,'rows':len(indices)})
            check_stat(p);events=meter.events[eventstart:]
            details={'bucket':p['bucket'],'source_RG':g['row_group'],'source_rows':t.num_rows,'source_native_ids':sourceids,'partitions':parts,'source_actual_read_bytes':meter.total-start,'source_read_events':events,'source_column_transfer_bytes':{x['column']:sum(max(0,min(off+n,x['end'])-max(off,x['start']))for _,off,n in events)for x in g['chunks']},'source_selected_chunk_transfer_bytes':chunk_overlap(events,g),'observed_source_Arrow_bytes':t.nbytes}
            record=store.commit(key,ref,details);hook('after_data_commit',key);boundary.commit(key);hook('after_checkpoint',key);results.append(dict(key=key,**record['details']));meter.events.clear()
            if sum(x.stat().st_size for x in (root/'spool').rglob('data.parquet'))>c['limits']['spill']:raise Limit('SPILL_CAP')
            print('RG_COMMITTED',key,io.used,flush=True);del t
    expected=c['scope'];rows=sum(x['source_rows']for x in results);classes={n for x in results for n in x['source_native_ids']}
    if rows!=expected['daily_rows']or len(classes)!=expected['namespace']:raise Limit('FULL_NAMESPACE_CENSUS_MISMATCH_SPOOL_RETAINED')
    result={'source_rows':rows,'namespace':len(classes),'parts':results,'source_read_bytes_from_commits':sum(x['source_actual_read_bytes']for x in results),'whole_source_hashes':0}
    atomic_json(root/'projection.json',result);return result

def tail_math(rows,clock,memory,namespace_bound):
    vals=[];counts=Counter();seen=set();held=0;examples=[];n=0;latest=None
    for r in rows:
        n+=1
        if n>namespace_bound*31 or n*128>134217728:raise Limit('MONTH_NUMERIC_WORKSPACE_BOUND')
        seen.add(r['permaticker']);state,reason=N.C.classify(r['price_index_return'],r['return_status'],r['field_issue_mask'],r['assumed_available_at'],clock,accepted_v16_rules=True);counts[state+':'+reason]+=1
        if state=='VALID':vals.append(float(r['price_index_return']));a=r['assumed_available_at'];latest=max(latest,a)if latest else a
        elif state=='HELD':
            held+=1
            if len(examples)<10:examples.append({'bucket':r['v16_bucket'],'ordinal':r['v16_file_ordinal'],'reason':reason})
    numeric_input_bytes=sys.getsizeof(vals)+sum(sys.getsizeof(v)for v in vals)
    if numeric_input_bytes>134217728:raise Limit('OBSERVED_NUMERIC_INPUT_WORKSPACE_CAP')
    common={'definition_version':N.VERSION,'population_rows':n,'population_classes':len(seen),'valid_rows':len(vals),'held_rows':held,'reason_counts':dict(counts),'held_locator_examples':examples,'reference_assumed_at':clock.isoformat(),'latest_valid_assumed_at':latest.isoformat()if latest else None,'observed_numeric_input_bytes':numeric_input_bytes,'internal_kernel_workspace':'Not individuallyinstrumented; conservativeN*128precheck+OSRSShighwater measuredaroundkernel','actual_available_at':None,'actual_published_at':None}
    if held:z={'value':None,'status':'HELD_REFERENCE_MONTH'}
    elif not vals:z={'value':None,'status':'NATIVE_EMPTY_AFTER_QUALITY_FILTER'}
    else:z=N.K.tail_factor(vals)
    memory.sample('tail_math_after_kernel');z.update(common);return z

def tails(projected,root,clocks,c,io,memory,boundary):
    index={}
    for p in projected['parts']:
        for s in p['partitions']:index.setdefault(s['month'],[]).append({'key':p['key'],'bucket':p['bucket'],**s})
    reader=SpoolReader([root/'spool'/p['key']/'data.parquet'for p in projected['parts']],metadata_cap=c['limits']['metadata_cache']);out={};unknown=index.get('__UNKNOWN_MONTH__',[])
    for month,parts in sorted(index.items()):
        if month=='__UNKNOWN_MONTH__':continue
        key='tail_'+month;folder=root/'tail'/month;folder.mkdir(parents=True,exist_ok=True);target=folder/'value.json';receipt=folder/'receipt.json'
        if key in boundary.completed:
            pin=json.loads(receipt.read_text())
            if sha(target)!=pin['sha256']:raise RecoveryHold('TAIL_HASH_DRIFT')
            z=json.loads(target.read_text())
            if z['locator_partitions']!=parts:raise RecoveryHold('TAIL_INPUT_LOCATOR_DRIFT')
            out[month]=z;continue
        boundary.begin(key);io.stage='tail_spool_read_math'
        def stream():
            for part in parts:
                for batch in reader.batches(root/'spool'/part['key']/'data.parquet',part['row_group']):
                    memory.sample('tail_spool_batch',batch)
                    for r in batch.to_pylist():r['v16_bucket']=part['bucket'];yield r
        z=tail_math(stream(),clocks[month],memory,c['scope']['namespace'])
        if unknown:z.update(value=None,status='HELD_UNKNOWN_DATE_REFERENCE',unknown_date_locator_partitions=unknown)
        z.update(month=month,locator_partitions=parts);atomic_json(target,z);atomic_json(receipt,{'sha256':sha(target),'definition_version':N.VERSION});boundary.commit(key);out[month]=z
        print('TAIL_COMMITTED',month,z['status'],flush=True)
    if sum(z['population_rows']for z in out.values())+sum(x['rows']for x in unknown)!=c['scope']['daily_rows']:raise Limit('TAIL_CENSUS_ROW_LOSS')
    atomic_json(root/'tail_summary.json',{'months':len(out),'rows':sum(z['population_rows']for z in out.values()),'unknown_date_rows':sum(x['rows']for x in unknown),'cached_footer_bytes':reader.metadata_bytes});return out

def betas(monthly,targets,tail,clocks,root,c,io,memory,boundary):
    resultrefs=[];seen=set();store=Spool(root/'beta_parts')
    for part in monthly:
        key=f'beta_{part["bucket"]}';ref={'monthly_pin':part,'policy':N.VERSION,'clock':c['clock']}
        if key in boundary.completed:
            rec=store.existing(key,ref)
            if rec is None:raise RecoveryHold('MISSING_BETA_COMMIT')
            resultrefs.append({'key':key,**rec['details']});seen.update(rec['details']['native_ids']);continue
        boundary.begin(key);stage=store.begin(key,ref);io.stage='monthly_shared_cache'
        path=Path(part['path'])
        if path.stat().st_size!=part['bytes']or sha(path)!=part['sha256']:raise Limit('MONTHLY_NARROW_CACHE_PIN_DRIFT')
        with path.open('rb')as f:t=pq.read_table(f,use_threads=False)
        memory.sample('monthly_shared_input',t,kind='history');by={}
        for r in t.to_pylist():
            if r['permaticker']in targets:by.setdefault(r['permaticker'],[]).append(r)
        results=[]
        for native,history in sorted(by.items()):
            if native in seen:raise Limit('DUPLICATE_TARGET_CLASS_ACROSS_BUCKETS')
            seen.add(native);history.sort(key=lambda r:r['month'])
            if len(history)>120:raise Limit('MONTHLY_HISTORY_NOT_LAST120')
            z=N.beta_window(history,tail,clocks,accepted_v16_rules=True)if history[-1]['month']==c['scope']['month']else{'value':None,'status':'NO_OBSERVED_TARGET_MONTH'}
            z.update(permaticker=native,source_id='OSAP:2026.10:BetaTailRisk',definition_version=N.VERSION,month=c['scope']['month'],decision_at=c['clock']);results.append(z);memory.sample('beta_class')
        atomic_json(stage/'details.json',results)
        schema=pa.schema([('permaticker',pa.int64()),('raw_value',pa.float64()),('status',pa.string()),('source_id',pa.string()),('definition_version',pa.string()),('month',pa.string()),('decision_at',pa.string()),('latest_required_assumed_at',pa.string()),('actual_available_at',pa.timestamp('ns',tz='UTC')),('actual_published_at',pa.timestamp('ns',tz='UTC'))])
        rows=[dict(permaticker=r['permaticker'],raw_value=r['value'],status=r['status'],source_id=r['source_id'],definition_version=N.VERSION,month=r['month'],decision_at=c['clock'],latest_required_assumed_at=r.get('latest_required_assumed_at'),actual_available_at=None,actual_published_at=None)for r in results]
        with (stage/'values.parquet').open('wb')as f:pq.write_table(pa.Table.from_pylist(rows,schema=schema),f,compression='zstd')
        rec=store.commit(key,ref,{'rows':len(results),'native_ids':sorted(by),'states':dict(Counter(r['status']for r in results))});boundary.commit(key);resultrefs.append({'key':key,**rec['details']});print('BETA_PART_COMMITTED',key,len(results),flush=True);del t,by,results
    missing=sorted(targets-seen)
    if missing:raise Limit('MISSING_TARGET_INPUT_KEYS_RETAINED:'+str(missing[:10]))
    if sum(r['rows']for r in resultrefs)!=c['scope']['targets']:raise Limit('TARGET_OUTPUT_KEY_COUNT')
    atomic_json(root/'beta_manifest.json',{'parts':resultrefs,'rows':len(seen),'scope':c['scope'],'version':N.VERSION});return resultrefs

def pipeline(plan,monthly,targets,clocks,root,c,io,memory,boundary,hook=lambda *_:None):
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    data=project(plan,root,c,io,memory,boundary,hook);tail=tails(data,root,clocks,c,io,memory,boundary);result=betas(monthly,targets,tail,clocks,root,c,io,memory,boundary)
    if sum(p.stat().st_size for p in root.rglob('*')if p.is_file())>c['limits']['spill']+c['limits']['output']:raise Limit('OUTPUT_AND_SPILL_CAP')
    atomic_json(root/'result.json',{'status':'COMPLETE_NATIVE_BETA_WAIT_INDEPENDENT_ACCEPTANCE','source_rows':data['source_rows'],'namespace':data['namespace'],'targets':len(targets),'Beta_parts':len(result),'version':N.VERSION,'original_monthly_reopens':0,'whole_source_hashes':0,'memory':memory.report(),'IO':io.report(),'coverage_increment':0})
