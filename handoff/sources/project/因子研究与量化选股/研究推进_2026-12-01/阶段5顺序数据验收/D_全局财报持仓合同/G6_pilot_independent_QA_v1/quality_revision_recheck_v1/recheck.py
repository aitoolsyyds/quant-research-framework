"""Independent quality-only revision QA; original source budget ZERO."""
import sys,json,hashlib,time,os,resource
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
from datetime import datetime,timezone
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
ORACLE=P.parent;DOMAIN=ORACLE.parent;STAGE=DOMAIN.parent
D=ORACLE/'data_run_v1'
R=STAGE/'持仓零值粒度质量修复_v1/real_release_v1'
TABLES=('holdings','holdings_ticker','holdings_investor')
LABEL='SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED'
sys.path.insert(0,str(ORACLE));import oracle

def write(name,obj): (P/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
def bind(path):
    path=Path(path).resolve();s=path.stat()
    return {'path':str(path),'bytes':s.st_size,'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'mtime_ns':s.st_mtime_ns}
def canonical(obj):return hashlib.sha256(json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def capture():
    delivery=json.loads((R/'delivery_manifest.json').read_text())
    paths=[R/'delivery_manifest.json',R.parent/'proposed_resolution.py',D/'affected_zero_flags.parquet',D/'manifest.json',ORACLE/'oracle.py']
    for b in delivery['files']:
        actual=bind(b['path']);assert all(actual[k]==b[k]for k in ('bytes','sha256'));paths.append(Path(b['path']))
    release=json.loads((R/'release.json').read_text())
    for t in TABLES:
        e=release['tables'][t];state=json.loads(Path(e['parent_state']['path']).read_text());spec=json.loads(Path(e['parent_spec']['path']).read_text())
        assert state['status']=='PARTIAL' and state['committed_rows']==122880
        # Pin only OUR3tablemetadata, never other mutable v3/B/C tables or global catalog.
        root=Path(e['parent_state']['path']).parent
        for name in ('state.json','spec.json','catalog.json'):paths.append(root/name)
        for b in json.loads((D/(t+'_after.json')).read_text()):
            actual=bind(b['path']);assert all(actual[k]==b[k]for k in ('bytes','sha256','mtime_ns'))
            paths.append(Path(b['path']))
        assert len(state['committed_parts'])==len(e['parts'])
        for parent,new in zip(state['committed_parts'],e['parts'],strict=True):
            assert parent['part_id']==new['parent_part_id'] and new['facts']['path']==str(root/parent['facts']['path'])
            assert new['facts']['sha256']==parent['facts']['sha256'] and new['facts']['bytes']==parent['facts']['bytes']
            for key in ('quality','errors','row_masks','qc'):paths.append(Path(new[key]['path']))
    return release,[bind(x)for x in sorted(set(paths))]

def load_D_index():
    masks={};total=0
    for b in pq.ParquetFile(D/'affected_zero_flags.parquet').iter_batches(batch_size=65536):
        d=b.to_pydict()
        for t,f,o in zip(d['table'],d['field'],d['parquet_physical_ordinal'],strict=True):
            assert t in TABLES and 0<=o<122880
            bits=masks.setdefault((t,f),bytearray(122880));assert bits[o]==0;bits[o]=1;total+=1
    assert total==3023012
    return masks

def index_compare(path,expected):
    remaining={k:bytearray(v)for k,v in expected.items()};n=extra=0
    for b in pq.ParquetFile(path).iter_batches(batch_size=65536):
        d=b.to_pydict()
        for t,f,o in zip(d['table'],d['field'],d['parquet_physical_ordinal'],strict=True):
            bits=remaining.get((t,f));n+=1
            if bits is None or not 0<=o<len(bits)or not bits[o]:extra+=1
            else:bits[o]=0
    missing=sum(sum(v)for v in remaining.values());assert extra==missing==0 and n==3023012
    return {'rows':n,'extra_or_duplicate':extra,'missing':missing}

def main():
    if (P/'STARTED.json').exists():raise RuntimeError('Preserve existing recheck; no automatic replay')
    write('STARTED.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'original_source_budget':0})
    release,before=capture();write('before_bindings.json',before)
    masks=load_D_index();changed_index=index_compare(release['changed_cells']['path'],masks)
    remaining={k:bytearray(v)for k,v in masks.items()}
    sys.path.insert(0,str(R));from reader import CorrectedReader
    reader=CorrectedReader(R/'release.json')
    totals=Counter();reports=[];start=time.monotonic()
    for t in TABLES:
        e=release['tables'][t];root=Path(e['parent_state']['path']).parent
        spec=json.loads(Path(e['parent_spec']['path']).read_text());state=json.loads(Path(e['parent_state']['path']).read_text())
        counters=Counter();perfield=Counter();allqcs={}
        sample=pq.read_schema(e['parts'][0]['facts']['path']);physical=sample.names
        default_blocked=False
        try:next(reader.iter_facts(t,['row_issue_mask'],max_total_rows=122880,max_total_bytes=16*1024**2))
        except RuntimeError as ex:default_blocked='PARTIAL' in str(ex)
        assert default_blocked
        try:
            next(reader.iter_facts(t,['row_issue_mask'],purpose='committed_partial_data_qa',filters=[('row_issue_mask','=',1)],max_total_rows=122880,max_total_bytes=16*1024**2))
            raise AssertionError('rowmask prefilter accepted')
        except ValueError as ex:assert 'rowmask' in str(ex)
        virtual=['published_at','available_at','assumed_available_at','availability_model_id','source_file_id','source_table']
        facts_reader=reader.iter_facts(t,physical+virtual,purpose='committed_partial_data_qa',max_batch_rows=2048,max_batch_bytes=16*1024**2,max_total_rows=122880,max_total_bytes=512*1024**2)
        quality_columns=pq.read_schema(e['parts'][0]['quality']['path']).names
        qreader=reader.iter_sidecar(t,'quality',quality_columns,max_total_rows=122880,max_total_bytes=128*1024**2)
        rmreader=reader.iter_sidecar(t,'row_masks',['parquet_physical_ordinal','row_issue_mask'],max_total_rows=122880,max_total_bytes=16*1024**2)
        for oldpart,newpart in zip(state['committed_parts'],e['parts'],strict=True):
            oldfacts=pq.ParquetFile(root/oldpart['facts']['path']).iter_batches(batch_size=2048,use_threads=False)
            oldquality=pq.ParquetFile(root/oldpart['quality']['path']).iter_batches(batch_size=2048,use_threads=False)
            delta=Counter();sum_flags=Counter();partrows=0
            for f,q in zip(oldfacts,oldquality,strict=True):
                corrected=next(facts_reader);nq=next(qreader);rm=next(rmreader);n=len(f)
                assert n==len(q)==len(corrected)==len(nq)==len(rm)
                assert corrected.schema.metadata[b'quality_revision']==release['version'].encode()
                assert nq.schema.metadata[b'quality_revision']==release['version'].encode()
                assert corrected['parquet_physical_ordinal'].to_pylist()==list(range(counters['rows'],counters['rows']+n))
                assert q.column(0).to_pylist()==nq.column(0).to_pylist()==rm.column(0).to_pylist()==corrected['parquet_physical_ordinal'].to_pylist()
                for name in physical:
                    if name=='row_issue_mask':continue
                    assert f.column(f.schema.get_field_index(name)).equals(corrected[name].combine_chunks()),(t,name)
                    counters['unchanged_physical_cells']+=n
                    if name in [x['name']for x in spec['fields']]:counters['canonical_value_cells']+=n
                for name in virtual:
                    if name in ('source_file_id','source_table'):
                        assert set(corrected[name].to_pylist())=={spec['source_file_id']if name=='source_file_id'else t}
                    else:assert corrected[name].null_count==n
                    counters['unchanged_virtual_cells']+=n
                any_bad=[False]*n
                for name in quality_columns:
                    old=q.column(q.schema.get_field_index(name));new=nq[name].combine_chunks()
                    if not name.startswith('context__')or not name.endswith('__'+LABEL):
                        assert old.equals(new),(t,name);counters['unchanged_non_target_quality_cells']+=n;continue
                    field=name[len('context__'):-len('__'+LABEL)];config=next(x for x in spec['fields']if x['name']==field)
                    vals=f.column(f.schema.get_field_index(field)).to_pylist();oo=old.to_pylist();nn=new.to_pylist()
                    for i,(value,was,now)in enumerate(zip(vals,oo,nn,strict=True)):
                        ordinal=counters['rows']+i
                        if value is None:expected=False
                        else:
                            sign,digits,exp=value.as_tuple();shift=Decimal((sign,digits,exp-(config['scale_power10']-1)))
                            expected=bool(oracle.domain(shift,[{'check':'integral'}])[0])
                        assert now==int(expected),(t,field,ordinal,'wrong corrected context')
                        counters['target_context_cells_checked']+=1;sum_flags[field]+=now;any_bad[i]|=bool(now)
                        if value is not None and value!=0 and expected:counters['true_nonzero_resolution_violations']+=1
                        if was!=now:
                            assert was==1 and now==0 and value==0
                            bits=remaining[t,field];assert bits[ordinal]==1;bits[ordinal]=0
                            delta[field]+=1;perfield[field]+=1;counters['changed_context_cells']+=1
                        else:assert was==now
                oldmask=f.column(f.schema.get_field_index('row_issue_mask')).to_pylist()
                newmask=rm['row_issue_mask'].to_pylist();readmask=corrected['row_issue_mask'].to_pylist()
                for old,new,read,bad in zip(oldmask,newmask,readmask,any_bad,strict=True):
                    expected=(old&~8192)|(8192 if bad else 0)
                    assert new==read==expected and (old&~8192)==(new&~8192)
                    counters['rowmask_cells_checked']+=1;counters['changed_rowmask_rows']+=old!=new
                counters['rows']+=n;partrows+=n
            assert partrows==newpart['rows']
            oldqc=json.loads((root/oldpart['qc']['path']).read_text());newqc=json.loads(Path(newpart['qc']['path']).read_text())
            assert oldqc.keys()==newqc.keys()
            for name,cs in oldqc.items():
                assert cs.keys()==newqc[name].keys()
                for key,value in cs.items():
                    expected=value-delta[name]if key==LABEL else value
                    assert newqc[name][key]==expected,(t,name,key)
                    counters['QC_scalar_entries_checked']+=1;counters['changed_QC_entries']+=expected!=value
                    if key==LABEL:assert expected==sum_flags[name]
                allqcs.setdefault(name,Counter()).update(newqc[name])
            expected_errors=Counter();removed=0
            for batch in pq.ParquetFile(root/oldpart['errors']['path']).iter_batches(batch_size=65536):
                d=batch.to_pydict()
                for ordinal,index,code in zip(d['parquet_physical_ordinal'],d['field_index'],d['code'],strict=True):
                    field=spec['fields'][index]['name'];bits=masks.get((t,field))
                    if code==2007 and bits is not None and bits[ordinal]:removed+=1
                    else:expected_errors[ordinal,index,code]+=1
            actual_errors=Counter()
            for batch in pq.ParquetFile(newpart['errors']['path']).iter_batches(batch_size=65536):
                d=batch.to_pydict();actual_errors.update(zip(d['parquet_physical_ordinal'],d['field_index'],d['code'],strict=True))
            assert actual_errors==expected_errors and removed==sum(delta.values())
            counters['errors2007_removed_checked']+=removed;counters['errors_kept_checked']+=sum(expected_errors.values())
        for it in (facts_reader,qreader,rmreader):
            try:next(it);raise AssertionError('extra corrected rows')
            except StopIteration:pass
        error_reader_rows=0
        for batch in reader.iter_sidecar(t,'errors',['parquet_physical_ordinal','field_index','code'],max_total_rows=4000000,max_total_bytes=256*1024**2):error_reader_rows+=len(batch)
        assert error_reader_rows==counters['errors_kept_checked']
        assert reader.qc(t)=={name:dict(cs)for name,cs in allqcs.items()}
        assert counters['rows']==122880
        for k,v in counters.items():totals[k]+=v
        reports.append({'table':t,'status':'PASS_CORRECTED_QUALITY_SCOPE_ONLY','counts':counters,'changed_fields':perfield,'PARTIAL_default_rejected':True,'rowmask_prefilter_rejected':True,'quality_revision':release['version'],'actual_assumed_time_NULL':True})
        print(json.dumps({'table':t,'rows':counters['rows'],'changed_cells':counters['changed_context_cells'],'changed_masks':counters['changed_rowmask_rows']}),flush=True)
    missing=sum(sum(x)for x in remaining.values());assert missing==0
    assert totals['changed_context_cells']==3023012 and totals['changed_rowmask_rows']==267303 and totals['canonical_value_cells']==7864320
    _,after=capture();write('after_bindings.json',after);assert before==after,'INPUT_DATA_OR_RELEASE_DRIFT'
    result={'status':'PASS_QUALITY_REVISION_INDEPENDENT_RECHECK_SCOPE_PENDING_CONTROLLER','oracle_binding':bind(ORACLE/'oracle.py'),'release_version':release['version'],'tables':reports,'totals':totals,'release_changed_index_vs_D':changed_index,'actual_quality_delta_vs_D':{'matched':3023012,'missing':missing,'extra':0},'original_source_body_RG_reads':0,'full_numeric_source_recomputation':False,'unchanged_canonical_values_basis':'Sameoldparentfacts hash plusallCorrectedReader canonicalcells exactcompare;priorD sourceQA remainsfrozen','before_after_binding_entries':len(before),'binding_drift':False,'python':sys.executable,'python_version':sys.version,'pyarrow_version':pa.__version__,'ru_maxrss_bytes_macos':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'wall_seconds_not_benchmark':time.monotonic()-start,'finished_at_utc':datetime.now(timezone.utc).isoformat(),'limits':['Onlyexisting3RG0correction','Actualtrue_nonzero_resolution_violation_count0;futurepositivecontrolseparateartificialtest','Publication/revision/entitypurpose restrictionsremain','NoB/Cmutabletable subdirectory inspected','NoA/sharedoracle/oldD writes']}
    write('result.json',result);print(json.dumps({'status':result['status'],'changed_cells':3023012,'masks':267303,'source_reads':0,'bindings':len(before)}),flush=True)
if __name__=='__main__':main()
