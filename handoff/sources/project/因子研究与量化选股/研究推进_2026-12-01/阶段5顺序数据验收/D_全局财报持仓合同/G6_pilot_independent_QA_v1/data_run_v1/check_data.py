"""Read-only three-table RG0 QA. Reuse frozen D oracle; never A convert/writers."""
import sys,json,hashlib,csv,os,time,resource
from collections import Counter,defaultdict
from datetime import date,datetime,timezone
from decimal import Decimal
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
ORACLE=P.parent
DOMAIN=ORACLE.parent
STAGE=DOMAIN.parent
A=STAGE/'全局公共清洗多表扩展_v3'
TABLES={'holdings':6,'holdings_ticker':29,'holdings_investor':29}
sys.path.insert(0,str(ORACLE))
import oracle

def write(name,obj):
    (P/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
def bind(path):
    path=Path(path).resolve();s=path.stat()
    return {'path':str(path),'bytes':s.st_size,'mtime_ns':s.st_mtime_ns,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}
def capture(table):
    root=A/'production/tables'/table
    spec=json.loads((root/'spec.json').read_text());state=json.loads((root/'state.json').read_text())
    assert spec['table']==table and len(spec['fields'])==TABLES[table]
    assert state['status']=='PARTIAL' and state['committed_rows']==122880 and spec['authorized_groups']==[0]
    assert state['authorized_scope_complete'] and state['next_source_rg']==0 and state['next_source_offset']==122880
    paths=[root/x for x in ['spec.json','state.json','catalog.json']]
    offset=0
    for part in state['committed_parts']:
        assert part['ordinal_min']==offset and part['ordinal_max']==offset+part['rows']-1
        for r in part['source_ranges']:
            assert r['rg']==0 and r['offset']==offset and r['ordinal_start']==offset
            offset+=r['rows']
        for key in ['facts','quality','errors','keys','qc']:
            r=part[key];f=(root/r['path']).resolve();assert f.is_relative_to(root.resolve())
            b=bind(f);assert all(b[k]==r[k]for k in ['bytes','mtime_ns','sha256']);paths.append(f)
        paths.append((root/part['facts']['path']).parent/'receipt.json')
    assert offset==122880
    for k in ['global_key_flags','global_key_qc']:
        r=state[k];b=bind(root/r['path']);assert all(b[x]==r[x]for x in ['bytes','mtime_ns','sha256']);paths.append(root/r['path'])
    return root,spec,state,[bind(x)for x in paths]

def metadata_check(table,spec):
    accepted=json.loads((DOMAIN/'G6_config_v1/table_specs.json').read_text())[table]
    assert spec['candidate_keys']==accepted['candidate_keys'] and spec['entity_kind']==accepted['entity_kind']
    assert [f['name']for f in spec['fields']]==[f['name']for f in accepted['fields']]
    result=[]
    for f,old in zip(spec['fields'],accepted['fields'],strict=True):
        for k in ['kind','decimal_precision','decimal_scale','source_unit','normalized_unit','scale_power10','currency_basis','semantic_count_int64_target','security_type_family','unit_role']:
            assert f[k]==old[k],(table,f['name'],k)
        if f['semantic_count_int64_target']:assert f['domain_checks']==oracle.count_rules()
        elif f['name']=='securitytype':assert f['domain_checks']==[{'check':'allowed_codes','values':old['allowed_codes']}]
        elif f['source_unit'] in ('USD millions','unit thousands'):assert f['domain_checks']==[{'check':'nonnegative'}]
        else:assert f['domain_checks']==[]
        result.append({'name':f['name'],'source_unit':f['source_unit'],'normalized_unit':f['normalized_unit'],'scale':f['scale_power10'],'currency_basis':f['currency_basis'],'role':f['unit_role'],'count_target':f['semantic_count_int64_target'],'domain_checks':f['domain_checks'],'pass':True})
    return result

def streams(root,state,cmp):
    for part in state['committed_parts']:
        iters=[pq.ParquetFile(root/part[k]['path']).iter_batches(batch_size=2048,use_threads=False)for k in ['facts','quality','keys']]
        error_rows=pq.read_table(root/part['errors']['path']).to_pylist()
        errors={(r['parquet_physical_ordinal'],r['field_index'],r['code'])for r in error_rows}
        assert len(errors)==len(error_rows)
        qc=json.loads((root/part['qc']['path']).read_text());expected=defaultdict(Counter)
        for facts,quality,keys in zip(*iters,strict=True):yield facts,quality,keys,errors,expected
        for ordinal,index,code in sorted(errors):
            cmp('unexpected_sparse_error',False,{'ordinal':ordinal,'field_index':index,'code':code})
        for n,cs in expected.items():
            for key in oracle.CODES+('rows','domain_violation_rows'):
                cmp('QC_summary',qc[n][key]==cs[key],{'field':n,'summary':key,'expected':cs[key],'actual':qc[n][key]})
            for key,value in cs.items():
                if key not in oracle.CODES+('rows','domain_violation_rows'):
                    cmp('QC_summary',qc[n][key]==value,{'field':n,'summary':key,'expected':value,'actual':qc[n][key]})

def check_table(table):
    marker=P/(table+'_SOURCE_STARTED.json')
    if marker.exists():raise RuntimeError('SOURCE_ALREADY_STARTED_NO_REPLAY: '+table)
    root,spec,state,before=capture(table);write(table+'_before.json',before)
    units=metadata_check(table,spec);write(table+'_field_metadata.json',units)
    source=Path(spec['source_path']);st=source.stat();pf=pq.ParquetFile(source)
    assert st.st_size==spec['source_bytes'] and st.st_mtime_ns==spec['source_mtime_ns']
    names=[f['name']for f in spec['fields']];assert names==pf.schema_arrow.names and pf.metadata.row_group(0).num_rows==122880
    assert all(str(f.type)=='string'for f in pf.schema_arrow)
    # Readonly legacy reader is separately pinned. New unified reader code is not needed to check persisted data.
    sys.path.insert(0,str(STAGE/'全局公共清洗有界扩展_v2'))
    from bounded_store import iter_facts
    gate=False
    try:next(iter_facts(root,table,['parquet_physical_ordinal'],max_total_rows=122880,max_total_bytes=32*1024**2))
    except RuntimeError as e:gate='PARTIAL' in str(e)
    assert gate
    logical=0
    fields=['parquet_physical_ordinal','published_at','available_at','assumed_available_at','availability_model_id','source_file_id','source_table']
    for b in iter_facts(root,table,fields,purpose='committed_partial_data_qa',max_batch_rows=2048,max_batch_bytes=1024**2,max_total_rows=122880,max_total_bytes=32*1024**2):
        assert b['parquet_physical_ordinal'].to_pylist()==list(range(logical,logical+len(b)))
        for n in ['published_at','available_at','assumed_available_at','availability_model_id']:assert b[n].null_count==len(b)
        assert set(b['source_file_id'].to_pylist())=={spec['source_file_id']} and set(b['source_table'].to_pylist())=={table}
        logical+=len(b)
    assert logical==122880
    assert capture(table)[3]==before,'DATA_DRIFT_BEFORE_SOURCE'
    counts=Counter();perfield=defaultdict(Counter);context=Counter();seenkeys={};mismatches=[];peak=Counter();start=time.monotonic()
    def cmp(kind,ok,detail):
        counts[kind+'_cells']+=1
        if not ok:
            counts[kind+'_differences']+=1
            if len(mismatches)<30:mismatches.append({'kind':kind,**detail})
    committed=streams(root,state,cmp)
    write(marker.name,{'table':table,'pid':os.getpid(),'started_at_utc':datetime.now(timezone.utc).isoformat(),'source':str(source),'row_groups':[0],'stream_calls':1,'no_replay':True})
    for raw in pf.iter_batches(batch_size=2048,row_groups=[0],columns=names,use_threads=False):
        facts,quality,keys,errors,partqc=next(committed)
        assert len(raw)==len(facts)==len(quality)==len(keys)
        rr,ff,qq,kk=(x.to_pydict()for x in [raw,facts,quality,keys]);n=len(raw);offset=counts['rows'];ordinals=list(range(offset,offset+n))
        assert ff['parquet_physical_ordinal']==qq['parquet_physical_ordinal']==kk['parquet_physical_ordinal']==ordinals
        assert ff['source_row_group']==[0]*n and ff['source_row_offset']==ordinals
        ev={};bad=[False]*n;domainbad=[False]*n;context_by_row=[0]*n;expected_context={}
        def sparse(ordinal,index,code):
            item=(ordinal,index,code);cmp('sparse_error',item in errors,{'ordinal':ordinal,'field':names[index],'code':code});errors.discard(item)
        for index,f in enumerate(spec['fields']):
            name=f['name'];values=[]
            for i,token in enumerate(rr[name]):
                result=oracle.evaluate(token,f);values.append(result.value);ordinal=offset+i
                cmp('value',ff[name][i]==result.value,{'ordinal':ordinal,'field':name,'expected':str(result.value),'actual':str(ff[name][i])})
                cmp('parse',qq[name][i]==result.parse_code,{'ordinal':ordinal,'field':name,'expected':result.parse_code,'actual':qq[name][i]})
                cmp('domain',qq['domain__'+name][i]==result.domain_mask,{'ordinal':ordinal,'field':name,'expected':result.domain_mask,'actual':qq['domain__'+name][i]})
                partqc[name][oracle.CODES[result.parse_code]]+=1;partqc[name]['rows']+=1;partqc[name]['domain_violation_rows']+=bool(result.domain_mask)
                perfield[name][oracle.CODES[result.parse_code]]+=1;perfield[name]['domain_violations']+=bool(result.domain_mask)
                if f['kind']=='decimal':
                    partqc[name]['observed_numeric_zero']+=result.value is not None and result.value==0;partqc[name]['observed_numeric_negative']+=result.value is not None and result.value<0
                    if result.value is not None:perfield[name]['numeric_valid']+=1;perfield[name]['zero']+=result.value==0;perfield[name]['negative']+=result.value<0
                bad[i]|=result.parse_code>=4 and result.parse_code!=10;domainbad[i]|=bool(result.domain_mask)
                if result.parse_code>=4:sparse(ordinal,index,result.parse_code)
                for code in result.domain_codes:sparse(ordinal,index,code)
            ev[name]=values
        def context_check(name,label,bit,code,flags):
            expected_context['context__'+name+'__'+label]=flags
            partqc[name][label]+=sum(flags);context[label]+=sum(flags)
            index=names.index(name)
            for i,flag in enumerate(flags):
                if flag:context_by_row[i]|=bit;sparse(offset+i,index,code)
        context_check('date','NOT_CALENDAR_QUARTER_END',1024,2005,[v is not None and (v.month,v.day)not in [(3,31),(6,30),(9,30),(12,31)]for v in ev['date']])
        if 'investorid'in ev:
            context_check('investorid','INVESTOR_ID_EXPECTED_SIX_CHARS_SOURCE_RETAINED',1024,2006,[v is not None and len(v)!=6 for v in ev['investorid']])
            context['leading_zero_investor_rows']+=sum(v is not None and v.startswith('0')for v in ev['investorid'])
        for f in spec['fields']:
            if 'reports1decimal'not in f.get('precision_contract','')or f['scale_power10']-1<1:continue
            # Reported one-decimal source resolution means normalized value is a multiple of10^(power-1).
            # Use exact tuple shift plus already signed independent integral rule, not A's regex.
            flags=[]
            for v in ev[f['name']]:
                if v is None:flags.append(False);continue
                sign,digits,exp=v.as_tuple();shifted=Decimal((sign,digits,exp-(f['scale_power10']-1)))
                flags.append(bool(oracle.domain(shifted,[{'check':'integral'}])[0]))
            context_check(f['name'],'SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED',8192,2007,flags)
        assert {k for k in qq if k.startswith('context__')}==set(expected_context)
        for name,flags in expected_context.items():
            for i,v in enumerate(flags):cmp('context',qq[name][i]==int(v),{'ordinal':offset+i,'field':name})
        for i in range(n):
            ordinal=offset+i;investor=table=='holdings_investor'
            mask=1|(2 if bad[i]else 0)|(512 if domainbad[i]else 0)|context_by_row[i]|(0 if investor else 4)
            expected={'row_issue_mask':mask,'native_security_id':None,'candidate_native_security_id':None,'native_key_state':'NOT_APPLICABLE_INVESTOR_ENTITY'if investor else'UNRESOLVED_NO_APPROVED_SECURITY_BRIDGE','entity_kind':spec['entity_kind'],'ordinary_pool_membership':None,'public_date':None}
            if table=='holdings':expected['position_unit_type']=rr['securitytype'][i]
            for name,v in expected.items():cmp('entity_and_row',ff[name][i]==v,{'ordinal':ordinal,'field':name,'expected':str(v),'actual':str(ff[name][i])})
            if investor:cmp('investor_not_unresolved_security',(ff['row_issue_mask'][i]&4)==0,{'ordinal':ordinal})
            def enc(ns):return ''.join('N:'if rr[k][i]is None else'S'+str(len(rr[k][i].encode()))+':'+rr[k][i]for k in ns)
            rh=hashlib.sha256(enc(spec['candidate_keys']).encode()).hexdigest();ph=hashlib.sha256(enc(names).encode()).hexdigest()
            cmp('raw_key_hash',rh==kk['raw_key_sha256'][i],{'ordinal':ordinal});cmp('payload_hash',ph==kk['payload_sha256'][i],{'ordinal':ordinal})
            key=tuple(v.isoformat()if isinstance(v,date)else v for v in (ev[k][i]for k in spec['candidate_keys']))
            for j,v in enumerate(key):cmp('typed_key',v==kk['k'+str(j)][i],{'ordinal':ordinal,'component':j})
            if key not in seenkeys:seenkeys[key]=[1,ph,rh,False,False]
            else:
                x=seenkeys[key];x[0]+=1;x[3]|=x[1]!=ph;x[4]|=x[2]!=rh
        counts['rows']+=n;counts['batches']+=1
        for name,b in [('raw',raw),('facts',facts),('quality',quality),('keys',keys)]:peak[name]=max(peak[name],b.get_total_buffer_size())
        if counts['batches']%20==0:print(json.dumps({'table':table,'rows':counts['rows'],'value_cells':counts['value_cells'],'differences':sum(v for k,v in counts.items()if k.endswith('_differences'))}),flush=True)
    try:next(committed);raise AssertionError('Committed rows beyondRG0')
    except StopIteration:pass
    assert counts['rows']==122880 and counts['value_cells']==122880*TABLES[table]
    expected_key={'committed_rows':counts['rows'],'unique_source_ordinals':counts['rows'],'ordinal_min':0,'ordinal_max':122879,'duplicate_member_rows':sum(x[0]for x in seenkeys.values()if x[0]>1),'conflicting_member_rows':sum(x[0]for x in seenkeys.values()if x[3]),'typed_key_collision_member_rows':sum(x[0]for x in seenkeys.values()if x[4]),'missing_key_rows':sum(x[0]for k,x in seenkeys.items()if None in k)}
    keyqc=json.loads((root/state['global_key_qc']['path']).read_text())
    for k,v in expected_key.items():assert v==keyqc[k]
    assert len(pq.read_table(root/state['global_key_flags']['path']))==0 and all(expected_key[k]==0 for k in ['duplicate_member_rows','conflicting_member_rows','typed_key_collision_member_rows','missing_key_rows'])
    after=capture(table)[3];write(table+'_after.json',after)
    drift=before!=after or source.stat().st_size!=st.st_size or source.stat().st_mtime_ns!=st.st_mtime_ns
    differences=sum(v for k,v in counts.items()if k.endswith('_differences'))
    result={'table':table,'status':'WAIT_DATA_DRIFT'if drift else'ISSUES'if differences else'PASS_RG0_VALUES_QUALITY_ENTITY_SCOPE_ONLY','counts':counts,'differences':differences,'first_differences':mismatches,'field_quality':perfield,'context_diagnostics':context,'key_report':expected_key,'data_binding_entries':len(before),'data_drift':drift,'original_RG_stream_calls':1,'original_RGs_read':[0],'source_total_rows':spec['source_rows'],'source_total_RGs':spec['source_row_groups'],'source_rows_not_checked':spec['source_rows']-122880,'committed_parts':len(state['committed_parts']),'partial_default_rejected':gate,'explicit_partial_rows':logical,'actual_assumed_times_NULL':True,'units_roles_metadata_checks':len(units),'batch_peak_buffers':peak,'wall_seconds_not_benchmark':time.monotonic()-start,'semantic_limits':['No actualpublication/amendment/as-published evidence','OnlyRG0,notwhole table','No approvedsecuritybridge forposition/underlying summaries','Investor isN/AsecurityID,notunresolvedsecurity','Reporting-resolution flags preserve values,not automatic economicinvalidity','No factor/ratio/score/return/effect']}
    write(table+'_result.json',result);print(json.dumps({'table':table,'status':result['status'],'value_cells':counts['value_cells'],'differences':differences,'data_drift':drift}),flush=True)
    return result

def main():
    frozen=json.loads((ORACLE/'manifest.json').read_text())
    for b in frozen['outputs']:
        current=bind(b['path']);assert all(current[k]==b[k]for k in ['path','bytes','sha256'])
    # Verify the separately approved oracle bytes, without modifying/copying its implementation.
    write('oracle_binding.json',bind(ORACLE/'oracle.py'))
    reader_paths=[A/'unified_reader.py',STAGE/'全局公共清洗有界扩展_v2/bounded_store.py',STAGE/'全局公共清洗有界扩展_v2/public_api.py',A/'domain_clean.py']
    write('reader_code_before.json',[bind(x)for x in reader_paths])
    results=[]
    for t in TABLES:
        try:results.append(check_table(t))
        except Exception as e:
            failure={'table':t,'status':'FAILED_RETAINED_NO_REPLAY','exception_type':type(e).__name__,'error':str(e),'source_started':(P/(t+'_SOURCE_STARTED.json')).exists()}
            write(t+'_failure.json',failure);results.append(failure)
            print(json.dumps(failure,ensure_ascii=False),flush=True)
    reader_after=[bind(x)for x in reader_paths];write('reader_code_after.json',reader_after)
    original_reader=json.loads((P/'reader_code_before.json').read_text())
    summary={'status':'PASS_THREE_RG0_QA_SCOPE_PENDING_CONTROLLER'if all(r['status']=='PASS_RG0_VALUES_QUALITY_ENTITY_SCOPE_ONLY'for r in results)else'ISSUES_OR_FAILED_RETAINED','tables':results,'value_cells':sum(r.get('counts',{}).get('value_cells',0)for r in results),'parse_quality_cells':sum(r.get('counts',{}).get('parse_cells',0)for r in results),'domain_quality_cells':sum(r.get('counts',{}).get('domain_cells',0)for r in results),'reader_code_changed':original_reader!=reader_after,'reader_change_is_data_drift':False,'python':sys.executable,'python_version':sys.version,'pyarrow_version':pa.__version__,'ru_maxrss_bytes_macos':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'finished_at_utc':datetime.now(timezone.utc).isoformat(),'production_writes':0,'A_convert_used_as_oracle':False,'oracle_version':oracle.VERSION,'no_source_replay':True}
    write('summary.json',summary)
    print(json.dumps({k:summary[k]for k in ['status','value_cells','parse_quality_cells','domain_quality_cells','reader_code_changed']}),flush=True)
    if summary['status']!='PASS_THREE_RG0_QA_SCOPE_PENDING_CONTROLLER':raise SystemExit(2)
if __name__=='__main__':main()
