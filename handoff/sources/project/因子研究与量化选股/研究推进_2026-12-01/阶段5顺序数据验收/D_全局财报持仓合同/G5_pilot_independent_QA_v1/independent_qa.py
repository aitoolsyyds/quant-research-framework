"""One RG0 source stream, independent stdlib oracle, no A writers/converters invoked."""
import csv,hashlib,json,re,sys,time,resource
from collections import Counter,defaultdict
from datetime import date,datetime,timezone
from decimal import Decimal,InvalidOperation
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
DOMAIN=P.parent
STAGE=DOMAIN.parent
A=STAGE/'全局公共清洗有界扩展_v2'
ROOT=A/'production'
CODES=['VALID','SOURCE_NULL','EMPTY_STRING','NOT_APPLICABLE','INVALID_NUMERIC','NONFINITE','PRECISION_LOSS','INVALID_DATE','INVALID_BOOLEAN','INVALID_NATIVE_ID','UNKNOWN_CODE_PRESERVED','RANGE_OVERFLOW','UNIT_ROLE_UNRESOLVED']
NUM=re.compile(r'^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$')
ISO=re.compile(r'^[0-9]{4}-[0-9]{2}-[0-9]{2}$')

def write(name,obj):
    (P/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')

def bind(path):
    path=Path(path).resolve();s=path.stat()
    return {'path':str(path),'bytes':s.st_size,'mtime_ns':s.st_mtime_ns,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}

def canonical(obj):
    return hashlib.sha256(json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()

def oracle(token,f):
    if token is None:return None,1
    if token=='':return None,2
    if f.get('not_applicable') and token=='N/A':return None,3
    kind=f['kind']
    if kind=='decimal':
        if token.lower() in ('nan','+nan','-nan','inf','+inf','-inf','infinity','+infinity','-infinity'):return None,5
        if NUM.fullmatch(token) is None:return None,4
        try:d=Decimal(token)
        except InvalidOperation:return None,4
        sign,digits,exp=d.as_tuple();exp+=f.get('scale_power10',0)
        # Tuple adjustment is exact, independent of Decimal's active arithmetic precision.
        if any(digits) and len(digits)+exp>f.get('decimal_precision',76)-f.get('decimal_scale',18):return None,11
        removed=-exp-f.get('decimal_scale',18)
        if removed>0 and any(digits[max(0,len(digits)-removed):]):return None,6
        return Decimal((sign,digits,exp)),0
    if kind=='date':
        if not ISO.fullmatch(token):return None,7
        try:return date.fromisoformat(token),0
        except ValueError:return None,7
    if kind!='text':raise ValueError('UNSUPPORTED_ORACLE_KIND: '+kind)
    return token,10 if f.get('allowed_codes') and token not in f['allowed_codes'] else 0

def oracle_tests():
    d={'kind':'decimal','decimal_precision':76,'decimal_scale':18,'scale_power10':0}
    cases=[(None,None,1),('',None,2),('NA',None,4),('NaN',None,5),('1e58',None,11),('1e-19',None,6),('0.000000000000000000000',Decimal(0),0),('-2',Decimal(-2),0),('1.234567890123456789',Decimal('1.234567890123456789'),0),('1234567890123456789012345678901234567890123456789012345678.123456789012345678',Decimal('1234567890123456789012345678901234567890123456789012345678.123456789012345678'),0),('1_000',None,4),(' 1',None,4)]
    checks=[]
    for token,expected,code in cases:
        got=oracle(token,d);assert got==(expected,code)
        checks.append({'token':token,'value':str(got[0]),'code':got[1],'pass':True})
    for token,value,code in [('2020-02-29',date(2020,2,29),0),('2021-02-29',None,7),('20200101',None,7),('0000-01-01',None,7),('NA',None,7)]:
        assert oracle(token,{'kind':'date'})==(value,code);checks.append({'token':token,'pass':True})
    assert oracle('NA',{'kind':'text'})==('NA',0)
    assert oracle('ARX',{'kind':'text','allowed_codes':['ARY','ARQ','ART']})==('ARX',10)
    checks.extend([{'test':'literal_NA_text_preserved','pass':True},{'test':'unknown_dimension_preserved_flagged','pass':True}])
    write('oracle_tests.json',{'status':'PASS_INDEPENDENT_ORACLE_FIXTURES','checks':checks,'count':len(checks),'no_A_kernel_import':True})

def capture():
    state=json.loads((ROOT/'state.json').read_text());spec=json.loads((ROOT/'spec.json').read_text())
    assert state['status']=='PARTIAL' and state['committed_rows']==122880 and len(state['committed_parts'])==7
    assert state['authorized_scope_complete'] and spec['authorized_groups']==[0] and spec['row_group_counts'][0]==122880
    assert len(spec['fields'])==112 and sum(f['kind']=='decimal'for f in spec['fields'])==105
    paths=[ROOT/'state.json',ROOT/'spec.json',ROOT/'catalog.json']
    for part in state['committed_parts']:
        for name in ('facts','quality','errors','keys','qc'):
            r=part[name];p=(ROOT/r['path']).resolve();assert p.is_relative_to(ROOT.resolve())
            b=bind(p);assert b['bytes']==r['bytes'] and b['mtime_ns']==r['mtime_ns'] and b['sha256']==r['sha256']
            paths.append(p)
        paths.append((ROOT/part['facts']['path']).parent/'receipt.json')
    for k in ('global_key_flags','global_key_qc'):
        r=state[k];b=bind(ROOT/r['path']);assert all(b[x]==r[x]for x in ['bytes','mtime_ns','sha256']);paths.append(ROOT/r['path'])
    return spec,state,[bind(p)for p in paths]

def main():
    if (P/'SOURCE_READ_STARTED.json').exists():raise RuntimeError('ONE_SOURCE_READ_ALREADY_STARTED; do not replay. Retain scene and ask controller.')
    spec,state,before=capture()
    write('before_bindings.json',before)
    source=Path(spec['source_path']);st=source.stat();pf=pq.ParquetFile(source)
    assert st.st_size==spec['source_bytes'] and st.st_mtime_ns==spec['source_mtime_ns']
    assert pf.num_row_groups==27 and pf.metadata.row_group(0).num_rows==122880
    names=[f['name']for f in spec['fields']]
    assert names==pf.schema_arrow.names and all(str(f.type)=='string'for f in pf.schema_arrow)
    old={(f['table'],f['field']):f for f in json.loads((DOMAIN/'field_contracts_176.json').read_text())['fields']}
    with (STAGE.parents[1]/'研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv').open(encoding='utf-8-sig')as f:
        official={(r['table'],r['field']):r for r in csv.DictReader(f)}
    metadata=[]
    for f in spec['fields']:
        d=old['fundamentals',f['name']];o=official['fundamentals',f['name']]
        assert f['source_unit']==d['source_unit']==o['unit'] and f['normalized_unit']==d['canonical_unit']
        assert d['unit_scale_literal']=='1' and f['scale_power10']==0 and f['currency_basis']==d['currency_basis']
        metadata.append({'name':f['name'],'kind':f['kind'],'source_unit':f['source_unit'],'normalized_unit':f['normalized_unit'],'currency_basis':f['currency_basis'],'scale_power10':0,'pass':True})
    write('field_unit_checks.json',metadata)
    # Read-only public gate check; never call append_scope/run/initialize/key QC writers.
    sys.path.insert(0,str(A))
    from bounded_store import iter_facts,whitelist
    rejected=False
    try:
        next(iter_facts(ROOT,'fundamentals',['ticker'],max_total_rows=122880,max_total_bytes=32*1024**2))
    except RuntimeError as e:
        rejected='PARTIAL' in str(e)
    assert rejected
    ps,ss=whitelist(ROOT,purpose='committed_partial_data_qa')
    assert ss['committed_rows']==122880
    logical_count=0
    for chunk in iter_facts(ROOT,'fundamentals',['parquet_physical_ordinal','published_at','available_at','assumed_available_at','availability_model_id','calendardate','public_date'],purpose='committed_partial_data_qa',max_batch_rows=2048,max_batch_bytes=1024**2,max_total_rows=122880,max_total_bytes=32*1024**2):
        assert chunk['parquet_physical_ordinal'].to_pylist()==list(range(logical_count,logical_count+len(chunk)))
        for n in ('published_at','available_at','assumed_available_at','availability_model_id'):assert chunk[n].null_count==len(chunk)
        logical_count+=len(chunk)
    assert logical_count==122880
    # Authorized complete scope uses persisted checkpoints: verify the read-only branch condition;
    # deliberately never invoke append_scope even if its short-circuit would normally avoid writes.
    assert ss['next_source_rg']==0 and ss['next_source_offset']==spec['row_group_counts'][0]
    spec2,state2,pre_stream=capture();assert pre_stream==before
    def committed_stream():
        for part in state['committed_parts']:
            streams=[pq.ParquetFile(ROOT/part[k]['path']).iter_batches(batch_size=2048,use_threads=False)for k in ('facts','quality','keys')]
            es=pq.read_table(ROOT/part['errors']['path']).to_pylist()
            errors={(r['parquet_physical_ordinal'],r['field_index'],r['code'])for r in es}
            assert len(errors)==len(es)
            qc=json.loads((ROOT/part['qc']['path']).read_text())
            perqc=defaultdict(Counter)
            for facts,quality,keys in zip(*streams,strict=True):
                yield part,facts,quality,keys,errors,perqc
            assert not errors,'Sparse error entries not matched by independent source oracle'
            for n,counts in perqc.items():
                for code in CODES:assert counts[code]==qc[n][code],(n,code)
                assert counts['rows']==qc[n]['rows'] and counts['domain_violation_rows']==qc[n]['domain_violation_rows']
    mismatch=[];counts=Counter();field_counts=defaultdict(Counter);dimensions=Counter();calendar=Counter();typedkeys={};batch_peak=Counter();start=time.monotonic()
    write('SOURCE_READ_STARTED.json',{'started_at_utc':datetime.now(timezone.utc).isoformat(),'pid':__import__('os').getpid(),'source':str(source),'row_groups':[0],'single_iter_batches_call':True,'replay_forbidden':True})
    def compare(kind,ok,detail):
        counts[kind+'_comparisons']+=1
        if not ok:
            counts[kind+'_mismatches']+=1
            if len(mismatch)<50:mismatch.append({'kind':kind,**detail})
    streams=committed_stream()
    # Exactly ONE source stream invocation; columns112, row_groups explicitly[0].
    for raw in pf.iter_batches(batch_size=2048,row_groups=[0],columns=names,use_threads=False):
        part,facts,quality,keys,error_set,perqc=next(streams)
        assert len(raw)==len(facts)==len(quality)==len(keys)
        n=len(raw);offset=counts['rows'];rr=raw.to_pydict();ff=facts.to_pydict();qq=quality.to_pydict();kk=keys.to_pydict()
        expected_ord=list(range(offset,offset+n))
        assert ff['parquet_physical_ordinal']==qq['parquet_physical_ordinal']==kk['parquet_physical_ordinal']==expected_ord
        assert ff['source_row_group']==[0]*n and ff['source_row_offset']==expected_ord
        expected_columns={};parsebad=[False]*n
        for index,f in enumerate(spec['fields']):
            name=f['name'];ev=[]
            for i,(token,actual,code,dm) in enumerate(zip(rr[name],ff[name],qq[name],qq['domain__'+name],strict=True)):
                expected,reason=oracle(token,f);ev.append(expected);ordinal=offset+i
                compare('source_value',actual==expected,{'ordinal':ordinal,'field':name,'expected':str(expected),'actual':str(actual)})
                compare('parse_quality',code==reason,{'ordinal':ordinal,'field':name,'expected':reason,'actual':code})
                domain=4 if name=='dimension' and expected is not None and expected not in f['allowed_codes'] else 0
                compare('domain_quality',dm==domain,{'ordinal':ordinal,'field':name,'expected':domain,'actual':dm})
                perqc[name][CODES[reason]]+=1;perqc[name]['rows']+=1;perqc[name]['domain_violation_rows']+=bool(domain)
                field_counts[name][CODES[reason]]+=1
                if expected is not None and f['kind']=='decimal':
                    field_counts[name]['valid_numeric']+=1;field_counts[name]['zero']+=expected==0;field_counts[name]['negative']+=expected<0
                parsebad[i]|=reason>=4
                if reason>=4:
                    item=(ordinal,index,reason);compare('sparse_errors',item in error_set,{'expected':item});error_set.discard(item)
                if domain:
                    item=(ordinal,index,1002);compare('sparse_errors',item in error_set,{'expected':item});error_set.discard(item)
            expected_columns[name]=ev
        for i in range(n):
            ordinal=offset+i;dim=rr['dimension'][i];ar=bool(dim and dim.startswith('AR'));mr=bool(dim and dim.startswith('MR'));fiscal=rr['fiscalperiod'][i]
            annual=dim in ('ARY','MRY');quarter=dim in ('ARQ','ART','MRQ','MRT')
            fiscal_bad=(annual and fiscal is not None and re.fullmatch(r'[0-9]{4}-FY',fiscal)is None)or(quarter and fiscal is not None and re.fullmatch(r'[0-9]{4}-Q[1-4]',fiscal)is None)
            dt=expected_columns['date'][i];rp=expected_columns['reportperiod'][i]
            date_bad=dt is not None and rp is not None and ((ar and dt<rp)or(mr and dt!=rp))
            unresolved=ff['native_security_id'][i]is None
            mask=1+(2 if parsebad[i]else 0)+(4 if unresolved else 0)+(256 if fiscal_bad else 0)+(512 if date_bad else 0)
            for col,expected in [('row_issue_mask',mask),('revision_state','AR'if ar else'MR'if mr else'UNKNOWN'),('history_use_restriction',0 if ar else 1),('public_date',dt if ar else None),('native_key_state','UNRESOLVED'if unresolved else'EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME')]:
                compare('row_time_and_state',ff[col][i]==expected,{'ordinal':ordinal,'field':col,'expected':str(expected),'actual':str(ff[col][i])})
            dimensions[dim]+=1;calendar['fiscal_period_mismatch_rows']+=bool(fiscal_bad);calendar['AR_MR_date_relation_flag_rows']+=bool(date_bad)
            cal=expected_columns['calendardate'][i];calendar['calendardate_distinct_from_date']+=cal!=dt;calendar['calendardate_after_date']+=bool(cal and dt and cal>dt)
            # Independent length-prefixed UTF8 encoding and stdlib SHA256.
            def enc(fields):return ''.join('N:'if rr[k][i]is None else'S'+str(len(rr[k][i].encode('utf-8')))+':'+rr[k][i]for k in fields)
            rawhash=hashlib.sha256(enc(spec['candidate_keys']).encode()).hexdigest();payloadhash=hashlib.sha256(enc(names).encode()).hexdigest()
            compare('raw_key_hash',rawhash==kk['raw_key_sha256'][i],{'ordinal':ordinal})
            compare('raw_payload_hash',payloadhash==kk['payload_sha256'][i],{'ordinal':ordinal})
            key=tuple(v.isoformat()if isinstance(v,date)else v for v in (expected_columns[k][i]for k in spec['candidate_keys']))
            for j,k in enumerate(key):compare('typed_key',kk['k'+str(j)][i]==k,{'ordinal':ordinal,'key_component':j})
            if key not in typedkeys:typedkeys[key]=[1,payloadhash,rawhash,False,False]
            else:
                x=typedkeys[key];x[0]+=1;x[3]|=x[1]!=payloadhash;x[4]|=x[2]!=rawhash
        counts['rows']+=n;counts['batches']+=1
        for label,table in [('raw',raw),('facts',facts),('quality',quality),('keys',keys)]:batch_peak[label]=max(batch_peak[label],table.get_total_buffer_size())
        if counts['batches']%10==0:print(json.dumps({'rows':counts['rows'],'source_value_cells':counts['source_value_comparisons'],'mismatches':sum(v for k,v in counts.items()if k.endswith('_mismatches')),'elapsed_s':round(time.monotonic()-start,2)}),flush=True)
    try:next(streams);raise AssertionError('Extra committed facts beyond sourceRG0')
    except StopIteration:pass
    assert counts['rows']==122880 and counts['source_value_comparisons']==13762560
    keyreport={'committed_rows':counts['rows'],'unique_typed_keys':len(typedkeys),'duplicate_member_rows':sum(x[0]for x in typedkeys.values()if x[0]>1),'conflicting_member_rows':sum(x[0]for x in typedkeys.values()if x[3]),'typed_key_collision_member_rows':sum(x[0]for x in typedkeys.values()if x[4]),'missing_key_rows':sum(x[0]for k,x in typedkeys.items()if None in k)}
    actual=json.loads((ROOT/state['global_key_qc']['path']).read_text())
    for k in ('committed_rows','duplicate_member_rows','conflicting_member_rows','typed_key_collision_member_rows','missing_key_rows'):assert keyreport[k]==actual[k]
    flags=pq.read_table(ROOT/state['global_key_flags']['path']);assert len(flags)==0 and all(keyreport[k]==0 for k in ('duplicate_member_rows','conflicting_member_rows','typed_key_collision_member_rows','missing_key_rows'))
    _,_,after=capture();write('after_bindings.json',after)
    drift=before!=after or source.stat().st_size!=st.st_size or source.stat().st_mtime_ns!=st.st_mtime_ns
    failed=sum(v for k,v in counts.items()if k.endswith('_mismatches'))
    result={'status':'WAIT_BINDING_DRIFT'if drift else'ISSUES'if failed else'PASS_FIRST_RG_INDEPENDENT_VALUE_QA_ONLY','counts':counts,'numeric_value_cells':122880*105,'field_source_cells':122880*112,'quality_cells':122880*112*2,'first_mismatches':mismatch,'source_stream_calls':1,'source_row_groups':[0],'other26RG_read':False,'source_RG_ordinal_range':[0,122879],'field_count':112,'numeric_field_count':105,'source_total_rows':spec['source_rows'],'unverified_source_rows':spec['source_rows']-122880,'field_quality':field_counts,'dimensions':dimensions,'calendar_diagnostics':calendar,'independent_key_report':keyreport,'part_binding_count':len(state['committed_parts']),'before_after_binding_entries':len(before),'binding_drift':drift,'partial_reader':{'default_rejected':rejected,'explicit_QA_rows':logical_count,'published_available_assumed_model_all_NULL':True,'as_published_not_claimed':True},'resume':{'authorized_scope_complete':True,'next_RG':0,'next_offset':122880,'7committed_parts_reusable':'Receipts/contiguous ranges verified; inspected early-return branch; writer not invoked','actual_resume_writer_test':False,'reason':'No A writes authorized; did not call append_scope'},'batch_peak_buffers':batch_peak,'wall_seconds':time.monotonic()-start,'ru_maxrss_bytes_macos':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'not_benchmark':True,'python':sys.executable,'python_version':sys.version,'pyarrow_version':pa.__version__,'limitations':['OnlyRG0,current112field spec,not all27RG','Native ID mapping independently not rederived; onlyNULL/state/mask consistency checked','Actualpublication/amendments/asofavailability stillNULL; no historicalpurpose release','Economic coalesce/ratio/quarterTTM/factor semantics not computed','Resume actualwriter not invoked; readonly checkpoint reuse verified'],'forbidden_actions_performed':[]}
    write('qa_result.json',result);print(json.dumps({'status':result['status'],'rows':counts['rows'],'source_value_cells':counts['source_value_comparisons'],'mismatches':failed,'binding_drift':drift}),flush=True)
    if drift or failed:raise SystemExit(2)

if __name__=='__main__':
    if sys.argv[1:]==['--test-only']:oracle_tests()
    elif sys.argv[1:]==['--run']:main()
    else:raise SystemExit('Use --test-only or --run (one source stream; no automatic replay)')
