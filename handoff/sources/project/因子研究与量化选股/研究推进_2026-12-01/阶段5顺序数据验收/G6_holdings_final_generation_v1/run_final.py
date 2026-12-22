from pathlib import Path
import sys,os,time,resource,shutil,json,traceback
from datetime import datetime,timezone
from decimal import Decimal
HERE=Path(__file__).resolve().parent;STAGE=HERE.parent;PREP=STAGE/'G6_追加衔接准备_v1';sys.path.insert(0,str(PREP))
from common_next import V3,OLD,REPAIR,TABLES,binding,checked,atomic_json,read_json,digest,fixed_contract_hash
from generations import freeze_seed,register_generation,compose_generations
from g6_store import append_scope
from source import ByteSource
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
M=OLD.parents[2]/'中控/新中控接手_2026-12-01'
TARGETS=('holdings',)

def event(name,**kw):
    row={'at_utc':datetime.now(timezone.utc).isoformat(),'event':name,**kw}
    with (HERE/'operations.jsonl').open('a') as f:f.write(json.dumps(row,default=str,ensure_ascii=False)+'\n');f.flush();os.fsync(f.fileno())
    print(json.dumps(row,default=str,ensure_ascii=False),flush=True)

def main():
    if (HERE/'STARTED.json').exists():raise RuntimeError('existing run;inspect exact checkpoint/no blindrestart')
    auths={t:read_json(M/'G6_holdings_剩余全表零安全运行授权_v1.json') for t in TARGETS};specs={t:read_json(V3/'production/tables'/t/'spec.json') for t in TARGETS};initial={t:read_json(V3/'production/tables'/t/'state.json') for t in TARGETS};bud=auths['holdings']['resource_limits'];source=ByteSource(max_cache_bytes=bud['source_cache_bytes'],max_batch_bytes=bud['source_batch_byte_limit'],max_rg_encoded_bytes=bud['RG_estimate_limit'],batch_rows=2048)
    refs=[];seeds={};pre=[]
    for t in TARGETS:
        a=auths[t];s=specs[t];assert a['data_contract_sha256']==fixed_contract_hash(s) and a['source_file_id']==s['source_file_id'] and a['resource_limits']==bud;assert initial[t]['committed_rows']==2088960 and initial[t]['authorized_scope_complete'];f=source.bind(s)
        assert 0 not in a['allowed_source_groups'] and max(f.metadata.row_group(g).total_byte_size for g in a['allowed_source_groups'])<bud['RG_estimate_limit']
        free=shutil.disk_usage(HERE).free;assert free>=bud['qc_spill_limit_bytes']+a['preflight_required_headroom_bytes']
        seeds[t]=freeze_seed(a['quality_seed'],t,HERE/'seeds'/t)
        tr=V3/'production/tables'/t;backup=HERE/'previous_metadata'/t;backup.mkdir(parents=True)
        for p in [tr/'catalog.json',Path(a['quality_seed'])]:
            dest=backup/p.name;shutil.copy2(p,dest);assert digest(dest)==digest(p)
        for p in initial[t]['committed_parts']:
            for key in ['facts','quality','errors','keys','qc']:
                b=binding(tr/p[key]['path']);assert b['sha256']==p[key]['sha256'];refs.append(b)
        pre.append({'table':t,'groups':a['allowed_source_groups'],'expected_new_rows':a['new_source_rows'],'expected_total':a['expected_total_committed_rows'],'source_rows':s['source_rows'],'authorized_RG_rows':[s['row_group_counts'][g] for g in a['allowed_source_groups']],'disk_free_bytes':free,'required_free_bytes':bud['qc_spill_limit_bytes']+a['preflight_required_headroom_bytes'],'source_current_stat':{'bytes':Path(s['source_path']).stat().st_size,'mtime_ns':Path(s['source_path']).stat().st_mtime_ns},'source_digest_inherited':s['source_file_id'],'source_rehash':False})
    # All three seeds and backups complete before the first real append.
    assert len(seeds)==1 and not source.reads
    inputs={'parent_part_bindings':refs,'seeds':{t:binding(p) for t,p in seeds.items()},'authorizations':[binding(M/'G6_holdings_剩余全表零安全运行授权_v1.json') for t in TARGETS],'receipts':[binding(M/n) for n in ['G6_零安全生产首批中控验收_v1.json','G6_追加质量版本衔接中控验收_v1.json']],'quality_release':binding(REPAIR/'release.json'),'code':[binding(PREP/n) for n in ['g6_store.py','generations.py','generation_reader.py','common_next.py']]+[binding(REPAIR/'g6_domain_clean.py'),binding(OLD/'source.py'),binding(OLD/'bounded_store.py'),binding(OLD/'key_qc.py')]};atomic_json(HERE/'input_manifest.json',inputs)
    atomic_json(HERE/'preflight.json',{'tables':pre,'limits':bud,'all_target_seeds_frozen_before_source_read':True,'source_reads':0,'python':sys.version,'executable':sys.executable,'pyarrow':pa.__version__})
    atomic_json(HERE/'STARTED.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'scope':'holdingsRG17..682only;noRG0..16 or summarysource' });start=time.monotonic();results={};genpaths=[]
    for t in TARGETS:
        a=auths[t];s=specs[t];tr=V3/'production/tables'/t;metrics={'rows':0,'batches':0,'raw_endpoint_cells':0,'decimal_positions':0};byrg={};event('table_start',table=t,groups=a['allowed_source_groups'])
        def witness(raw,facts,q,spec,rg,offset,ordinal,session):
            assert rg in a['allowed_source_groups'] and rg!=0;metrics['rows']+=len(raw);metrics['batches']+=1;byrg[rg]=byrg.get(rg,0)+len(raw)
            back=session.raw_cached(spec,[ordinal,ordinal+len(raw)-1],[f['name'] for f in spec['fields']])
            for f in spec['fields']:assert back[f['name']].to_pylist()==[raw[f['name']][0].as_py(),raw[f['name']][-1].as_py()]
            metrics['raw_endpoint_cells']+=2*len(spec['fields'])
            for f in spec['fields']:
                if f['kind']!='decimal':continue
                for i in sorted(set([0,len(raw)//2,len(raw)-1])):
                    tok=raw[f['name']][i].as_py();val=facts[f['name']][i].as_py();code=q[f['name']][i].as_py()
                    if tok in [None,'']:assert val is None
                    elif code==0:
                        tup=Decimal(tok).as_tuple();assert val==Decimal((tup.sign,tup.digits,tup.exponent+f['scale_power10']))
                    metrics['decimal_positions']+=1
            if byrg[rg]==spec['row_group_counts'][rg]:
                atomic_json(HERE/'progress'/t/f'RG{rg}.json',{'table':t,'RG':rg,'rows_observed':byrg[rg],'metrics':metrics.copy(),'production_checkpoint':str(tr/'state.json'),'observed_not_final_commit':True});event('RG_observed_complete',table=t,RG=rg,new_rows_seen=metrics['rows'],ru_maxrss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,disk_free_bytes=shutil.disk_usage(HERE).free)
        try:
            state=append_scope(tr,s,source,{},run_scope=a,target_part_bytes=bud['target_part_bytes'],max_part_bytes=bud['max_part_bytes'],max_groups_per_part=8,qc_memory_limit_bytes=bud['qc_memory_limit_bytes'],qc_spill_limit_bytes=bud['qc_spill_limit_bytes'],witness=witness)
            assert state['committed_rows']==a['expected_total_committed_rows'] and metrics['rows']==a['new_source_rows'];assert state['committed_parts'][:len(initial[t]['committed_parts'])]==initial[t]['committed_parts'];assert byrg=={g:s['row_group_counts'][g] for g in a['allowed_source_groups']}
            gen=register_generation(seeds[t],tr,HERE/'generations'/t,a,REPAIR/'g6_domain_clean.py');genpaths.append(gen)
            results[t]={'status':state['status'],'rows':state['committed_rows'],'new_rows':metrics['rows'],'parts':len(state['committed_parts']),'old_parts_preserved':len(initial[t]['committed_parts']),'new_source_RG_rows':byrg,'metrics':metrics,'generation':binding(gen),'global_key_QC':read_json(tr/state['global_key_qc']['path']),'remaining_source_rows':s['source_rows']-state['committed_rows']};atomic_json(HERE/'table_results'/f'{t}.json',results[t]);event('table_committed',table=t,rows=state['committed_rows'],state=state['status'])
        except BaseException as e:
            atomic_json(HERE/'failure.json',{'table':t,'error':str(e),'traceback':traceback.format_exc(),'source_session':source.stats(),'metrics':metrics,'state':binding(tr/'state.json'),'automatic_restart':False});raise
    expected={(t,g):1 for t in TARGETS for g in auths[t]['allowed_source_groups']};assert dict(source.reads)==expected and len(expected)==666
    assert all(digest(x['path'])==x['sha256'] for x in refs+inputs['code']+[inputs['quality_release']])
    for s in specs.values():source.bind(s)
    summaries=[STAGE/'G6_zero_safe_batch1_v1/generations'/t/'generation.json' for t in ('holdings_ticker','holdings_investor')]
    active=compose_generations(genpaths+summaries,HERE/'active_quality_registry.json','G6-ALL-TABLES-COMPLETE-ZERO-SAFE-20261201')
    atomic_json(HERE/'run_result.json',{'status':'PASS_AUTHORIZED_BATCH_BUILT_PENDING_ACTIVE_READER_QA','tables':results,'active_quality_registry':binding(active),'source_session':source.stats(),'new_source_RG_count':666,'RG0_reads':0,'production_restarts':0,'original_values_copied_or_rebuilt':0,'old_quality_rebuilt':0,'wall_seconds':time.monotonic()-start,'not_a_benchmark':True,'ru_maxrss_bytes_macos':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'stage5_signoff':None});event('batch_complete',tables=1,new_RG=666,wall_seconds=time.monotonic()-start)
if __name__=='__main__':main()
