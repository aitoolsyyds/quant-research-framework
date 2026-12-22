"""Controller-authorized RG1..26, unchanged accepted production core."""
from pathlib import Path
import sys,os,json,time,shutil,resource,traceback,platform
from decimal import Decimal
from datetime import datetime,timezone
from collections import Counter
HERE=Path(__file__).resolve().parent
CORE=HERE.parent/'全局公共清洗有界扩展_v2'
sys.path.insert(0,str(CORE))
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
from legacy import atomic_json,read_json,digest,canonical_hash,duckdb,G1
from bounded_store import append_scope,fixed_contract_hash,checked,iter_facts
from domain import native_lookup
from source import ByteSource
from public_api import PublicReader
M=HERE.parents[2]/'中控/新中控接手_2026-12-01'
AUTH=M/'G5_财报剩余26行组运行授权_v1.json'
ROOT=CORE/'production'

def event(name,**kw):
    row={'at_utc':datetime.now(timezone.utc).isoformat(),'event':name,**kw}
    with (HERE/'operations.jsonl').open('a') as f:f.write(json.dumps(row,ensure_ascii=False,default=str)+'\n');f.flush();os.fsync(f.fileno())
    print(json.dumps(row,ensure_ascii=False,default=str),flush=True)

def binding(p):
    p=Path(p);return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':digest(p)}

def main():
    auth=read_json(AUTH);spec=read_json(ROOT/'spec.json');old=read_json(ROOT/'state.json');limits=auth['resource_limits']
    assert auth['status']=='CONTROLLER_APPROVED_RUN_SCOPE' and auth['allowed_source_groups']==list(range(1,27))
    assert auth['data_contract_sha256']==fixed_contract_hash(spec) and auth['source_file_id']==spec['source_file_id']
    if (HERE/'previous_generation.json').exists():raise RuntimeError('run evidence already exists;inspect checkpoint and obtain exact retry,do not blindly restart')
    assert old['committed_rows']==122880 and old['status']=='PARTIAL' and len(old['committed_parts'])==7
    assert old['next_source_rg']==0 and old['next_source_offset']==122880
    previous=read_json(CORE/'delivery_manifest.json');immutable=[]
    for v in previous['files']:
        p=Path(v['path'])
        if p.name.endswith('.py') or str(p)==str(ROOT/'spec.json'):
            assert digest(p)==v['sha256'],str(p);immutable.append(binding(p))
    archive=HERE/'previous_generation';archive.mkdir()
    backups=[]
    for p in [ROOT/'spec.json',ROOT/'state.json',ROOT/'catalog.json',CORE/'delivery_manifest.json',CORE/'scope_and_handoff.json']:
        dest=archive/(('production_' if p.parent==ROOT else '')+p.name);shutil.copy2(p,dest);assert digest(dest)==digest(p);backups.append({'original':str(p),'backup':binding(dest)})
    oldparts=[]
    for part in old['committed_parts']:
        for k in ['facts','quality','errors','keys','qc']:
            p=checked(ROOT,part[k],deep=True);oldparts.append(binding(p))
    atomic_json(HERE/'previous_generation.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'status':'ARCHIVED_AND_HASH_VERIFIED_BEFORE_MUTATION','backups':backups,'oldpart_bindings':oldparts,'old_part_ids':[p['part_id'] for p in old['committed_parts']],'old_code_bindings':immutable,'authority':binding(AUTH),'generation':auth['generation'],'old_manifest_remains_historical':'old manifest/state/catalog describe RG0-only generation;updatedproductionstate requires this newgenerationreceipt;no claim old mutablehash stillcurrent'})
    source=ByteSource(max_cache_bytes=limits['source_cache_bytes'],max_batch_bytes=limits['source_batch_byte_limit'],max_rg_encoded_bytes=limits['RG_estimate_limit'],batch_rows=2048)
    footer=source.bind(spec);free=shutil.disk_usage(ROOT).free
    assert free>limits['qc_spill_limit_bytes']+64*1024**2
    estimates=[footer.metadata.row_group(i).total_byte_size for i in range(27)]
    assert max(estimates)<limits['RG_estimate_limit']
    atomic_json(HERE/'preflight.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'authority':auth,'authority_binding':binding(AUTH),'source_stat_footer_only':{'bytes':Path(spec['source_path']).stat().st_size,'mtime_ns':Path(spec['source_path']).stat().st_mtime_ns,'rows':footer.metadata.num_rows,'rowgroups':footer.metadata.num_row_groups,'uncompressed_RG_bytes':estimates,'inherited_sha256':spec['source_file_id'],'rehash':False},'actual_disk_free_bytes':free,'minimum_disk_free_for_QC_bytes':limits['qc_spill_limit_bytes']+64*1024**2,'core_code':{p.name:digest(p) for p in CORE.glob('*.py')},'environment':{'python':sys.version,'executable':sys.executable,'platform':platform.platform(),'pyarrow':pa.__version__,'duckdb':duckdb.__version__},'only_source_table':'fundamentals','only_source_RG':list(range(1,27))})
    lookup=native_lookup();start=time.monotonic();stats={'rows_seen':0,'batches':0,'raw_endpoint_cells':0,'decimal_sample_positions':0,'max_facts_batch_bytes':0,'max_quality_batch_bytes':0};byrg={};witnesses=[]
    event('run_start',pid=os.getpid(),generation=auth['generation'],source_groups=auth['allowed_source_groups'])
    def witness(raw,facts,quality,s,rg,offset,ordinal,session):
        stats['rows_seen']+=len(raw);stats['batches']+=1;stats['max_facts_batch_bytes']=max(stats['max_facts_batch_bytes'],facts.nbytes);stats['max_quality_batch_bytes']=max(stats['max_quality_batch_bytes'],quality.nbytes)
        back=session.raw_cached(s,[ordinal,ordinal+len(raw)-1],[f['name'] for f in s['fields']])
        for f in s['fields']:
            name=f['name'];assert back[name].to_pylist()==[raw[name][0].as_py(),raw[name][-1].as_py()]
        stats['raw_endpoint_cells']+=224
        samples=sorted(set([0,len(raw)//2,len(raw)-1]))
        for f in s['fields']:
            if f['kind']!='decimal':continue
            for i in samples:
                token=raw[f['name']][i].as_py();value=facts[f['name']][i].as_py();code=quality[f['name']][i].as_py()
                if token is None or token=='':assert value is None
                elif code==0:assert value==Decimal(token),(f['name'],rg,offset+i,token,value)
                stats['decimal_sample_positions']+=1
        ar=pc.starts_with(raw['dimension'],'AR');mr=pc.starts_with(raw['dimension'],'MR')
        assert pc.all(pc.fill_null(pc.equal(pc.filter(facts['public_date'],ar),pc.filter(facts['date'],ar)),True)).as_py()
        assert pc.filter(facts['public_date'],mr).null_count==pc.sum(pc.cast(mr,pa.int64())).as_py()
        g=byrg.setdefault(rg,{'rows':0,'batches':0,'field_quality':{},'dimensions':Counter()});assert offset==g['rows'];g['rows']+=len(raw);g['batches']+=1
        for name in quality.column_names:
            g['field_quality'].setdefault(name,Counter()).update({str(v['values']):v['counts'] for v in pc.value_counts(quality[name]).to_pylist()})
        g['dimensions'].update({str(v['values']):v['counts'] for v in pc.value_counts(raw['dimension']).to_pylist()})
        witnesses.append({'RG':rg,'offset':offset,'rows':len(raw),'first_ordinal':ordinal,'last_ordinal':ordinal+len(raw)-1,'raw_endpoint_cells':224,'decimal_sample_positions':len(samples)*105})
        if g['rows']==spec['row_group_counts'][rg]:
            atomic_json(HERE/('source_RG_QC/rg_'+str(rg).zfill(2)+'.json'),{'RG':rg,**g,'status':'SOURCE_STREAM_FULL_RG_OBSERVED;productioncommit controlled bystate','checkpoint_after_previous_commits':{'rows':read_json(ROOT/'state.json')['committed_rows'],'next_source_rg':read_json(ROOT/'state.json')['next_source_rg'],'next_source_offset':read_json(ROOT/'state.json')['next_source_offset']}})
            atomic_json(HERE/'progress.json',{'observed_complete_RG':sorted(byrg),'current_source_RG':rg,'source_rows_seen_this_generation':stats['rows_seen'],'committed_state_path':str(ROOT/'state.json'),'not_completion_receipt':True})
            event('RG_stream_complete',RG=rg,RG_rows=g['rows'],generation_rows=stats['rows_seen'],cache_bytes=session.bytes,ru_maxrss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    try:
        state=append_scope(ROOT,spec,source,lookup,run_scope=auth,target_part_bytes=limits['target_part_bytes'],max_part_bytes=limits['max_part_bytes'],max_groups_per_part=8,qc_memory_limit_bytes=limits['qc_memory_limit_bytes'],qc_spill_limit_bytes=limits['qc_spill_limit_bytes'],witness=witness)
        assert state['status']=='COMPLETE' and state['committed_rows']==3240442
        assert dict(source.reads)=={('fundamentals',i):1 for i in range(1,27)}
        assert stats['rows_seen']==3117562 and sorted(byrg)==list(range(1,27))
        assert state['committed_parts'][:7]==old['committed_parts']
        assert all(digest(x['path'])==x['sha256'] for x in oldparts)
        assert digest(ROOT/'spec.json')==next(v['backup']['sha256'] for v in backups if v['original']==str(ROOT/'spec.json'))
        assert all(digest(v['path'])==v['sha256'] for v in immutable)
        footer=source.bind(spec);assert footer.metadata.num_rows==3240442
        atomic_json(HERE/'actual_batch_witnesses.json',witnesses)
        atomic_json(HERE/'run_result.json',{'status':'PASS_PRODUCTION_BUILD_PENDING_INDEPENDENT_ACCEPTANCE','generation':auth['generation'],'rows':state['committed_rows'],'new_rows':stats['rows_seen'],'fields':112,'numeric_fields':105,'old_parts_preserved':7,'total_parts':len(state['committed_parts']),'metrics':stats,'source_session':source.stats(),'ru_maxrss':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'ru_maxrss_unit':'bytes on macOS;observed processpeak not enforcedRSSlimit','wall_seconds':time.monotonic()-start,'timing_not_benchmark':True,'global_key_qc':read_json(ROOT/state['global_key_qc']['path']),'source_original_RG_reads':{str(k):v for k,v in source.reads.items()},'other_source_tables_scanned':0,'core_conversion_changed':False,'actual_published_available_assumed':None,'controller_signoff':None,'stage5_overall_signoff':None})
        event('build_complete',rows=state['committed_rows'],parts=len(state['committed_parts']),wall_seconds=time.monotonic()-start)
    except BaseException as e:
        atomic_json(HERE/'failure.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'error_type':type(e).__name__,'error':str(e),'traceback':traceback.format_exc(),'source_session':source.stats(),'metrics':stats,'checkpoint':binding(ROOT/'state.json'),'automatic_restart':False})
        event('run_failed',error=str(e));raise
if __name__=='__main__':main()
