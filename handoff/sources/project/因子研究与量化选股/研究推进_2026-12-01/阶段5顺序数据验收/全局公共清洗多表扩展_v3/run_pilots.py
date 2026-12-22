from common import *
from configs import specs,lookups
from source import ByteSource
from table_store import append_scope
import pyarrow as pa,pyarrow.compute as pc
from decimal import Decimal
from datetime import datetime,timezone
import os,time,resource,traceback,sys,platform

def event(name,**kw):
    x={'at_utc':datetime.now(timezone.utc).isoformat(),'event':name,**kw}
    with (HERE/'operations.jsonl').open('a') as f:f.write(__import__('json').dumps(x,ensure_ascii=False,default=str)+'\n');f.flush();os.fsync(f.fileno())
    print(__import__('json').dumps(x,ensure_ascii=False,default=str),flush=True)

def main():
    assert read_json(HERE/'mechanism_checks.json')['status']=='PASS_ARTIFICIAL_DOMAINS_AND_REUSE'
    if (HERE/'run_started.json').exists():raise RuntimeError('existing source attempt;inspect explicit checkpoint,neverblindlyrestart')
    ss=specs();source=ByteSource();lookup=lookups();root=HERE/'production';root.mkdir(exist_ok=True);oldcat=read_json(OLD/'production/catalog.json');entries={}
    def bound(p):return {'path':str(p),'sha256':digest(p)}
    for t in ['descriptions','tickers','metrics','sp500']:
        entries[t]={'route':'frozen','family':oldcat['tables'][t]['family'],'frozen_metadata':[bound(Path(oldcat['tables'][t]['external_G1_state']))],'facts_copied':False}
    for t in ['fundamentals','stocks']:
        frozen=[OLD/'production/state.json',OLD/'production/spec.json'] if t=='fundamentals' else [Path(oldcat['tables'][t]['descriptor_path']),Path(oldcat['tables'][t]['adapter_path'])]
        entries[t]={'route':'frozen','family':oldcat['tables'][t]['family'],'frozen_metadata':[bound(p) for p in frozen],'facts_copied':False}
    entries.update({t:{'route':'domain','family':oldcat['tables'][t]['family'],'state_path':str(root/'tables'/t/'state.json'),'spec_path':str(root/'tables'/t/'spec.json'),'domain_version':VERSION,'scope':'RG0_ONLY_PILOT'} for t in TABLES})
    atomic_json(root/'catalog.json',{'version':VERSION,'tables':entries,'status':'PARTIAL_REGISTRY_WITH_EXTERNAL_COMPLETE_AND_LOCAL_RG0_PILOTS','no_global_join':True,'no_news_body_feed':True})
    frozenbind=[b for e in entries.values() for b in e.get('frozen_metadata',[])]+[bound(OLD/n) for n in ['bounded_store.py','bounded_kernel.py','source.py','key_qc.py','legacy.py','public_api.py']]
    atomic_json(HERE/'input_bindings.json',{'inputs':frozenbind,'adopted_configs':bound(OLD/'adopted_configs_117.json'),'controller_receipt_inputs':[bound(Path(s['receipt'])) for s in ss.values()],'other_source_reads':'G1cleanedtickers only for table-scoped native mapping;no originalother sourcebody','originalGBhashes':'inherited from signedmodules;stat/footer checked;no rehash'})
    pre=[]
    for t,s in ss.items():
        f=source.bind(s);assert f.metadata.row_group(0).total_byte_size<source.max_rg_encoded_bytes
        pre.append({'table':t,'all_rows':s['source_rows'],'fields':len(s['fields']),'RG0_rows':s['row_group_counts'][0],'RG0_estimate_bytes':f.metadata.row_group(0).total_byte_size,'authorized_RG':[0]})
    atomic_json(HERE/'preflight.json',{'tables':pre,'source_body_reads':0,'source_budget':source.stats(),'code_at_start':{p.name:digest(p) for p in HERE.glob('*.py')},'environment':{'python':sys.version,'executable':sys.executable,'platform':platform.platform(),'pyarrow':pa.__version__,'duckdb':duckdb.__version__},'QC_memory_bytes':128*1024**2,'QC_spill_bytes':512*1024**2,'all_existing_facts_readonly':True})
    atomic_json(HERE/'run_started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc).isoformat(),'authorized_tables':TABLES,'authorized_groups_each':[0],'stage':5,'controller_signoff':None});start=time.monotonic();results={}
    for t,s in ss.items():
        table_root=root/'tables'/t;metrics={'rows':0,'batches':0,'raw_endpoint_cells':0,'decimal_positions':0};witnesses=[];event('table_start',table=t)
        def witness(raw,facts,quality,spec,rg,offset,ordinal,session):
            assert rg==0;metrics['rows']+=len(raw);metrics['batches']+=1
            sample=[ordinal,ordinal+len(raw)-1];back=session.raw_cached(spec,sample,[f['name'] for f in spec['fields']])
            for f in spec['fields']:assert back[f['name']].to_pylist()==[raw[f['name']][0].as_py(),raw[f['name']][-1].as_py()]
            metrics['raw_endpoint_cells']+=2*len(spec['fields'])
            for f in spec['fields']:
                if f['kind']!='decimal':continue
                for i in sorted(set([0,len(raw)//2,len(raw)-1])):
                    token=raw[f['name']][i].as_py();val=facts[f['name']][i].as_py();code=quality[f['name']][i].as_py()
                    if token in [None,'']:assert val is None
                    elif code==0:
                        d=Decimal(token);a=d.as_tuple();expected=Decimal((a.sign,a.digits,a.exponent+f['scale_power10']));assert val==expected,(t,f['name'],token,val,expected)
                    metrics['decimal_positions']+=1
            if t=='holdings_investor':assert pc.all(pc.equal(facts['native_key_state'],'NOT_APPLICABLE_INVESTOR_ENTITY')).as_py() and not pc.any(pc.not_equal(pc.bit_wise_and(facts['row_issue_mask'],4),0)).as_py()
            witnesses.append({'RG':rg,'offset':offset,'rows':len(raw),'first_ordinal':ordinal,'last_ordinal':ordinal+len(raw)-1})
        try:
            state=append_scope(table_root,s,source,lookup,witness=witness)
            assert state['status']=='PARTIAL' and state['committed_rows']==s['row_group_counts'][0] and source.reads[(t,0)]==1
            atomic_json(HERE/'table_reports'/t/'batch_witnesses.json',witnesses)
            results[t]={'status':'PASS_RG0_STORAGE_AND_QA_PENDING_DOMAIN_ACCEPTANCE','rows':state['committed_rows'],'fields':len(s['fields']),'parts':len(state['committed_parts']),'metrics':metrics,'remaining_rows':s['source_rows']-state['committed_rows'],'state_path':str(table_root/'state.json'),'state_sha256':digest(table_root/'state.json'),'key_QC':read_json(table_root/state['global_key_qc']['path']),'source_rg_reads':1,'full_table':False}
            atomic_json(HERE/'table_reports'/t/'run_result.json',results[t]);event('table_complete',table=t,rows=state['committed_rows'],parts=len(state['committed_parts']))
        except BaseException as e:
            atomic_json(HERE/'failure.json',{'table':t,'error':str(e),'traceback':traceback.format_exc(),'source_session':source.stats(),'completed_tables':list(results),'automatic_restart':False});event('table_failed',table=t,error=str(e));raise
    assert dict(source.reads)=={(t,0):1 for t in TABLES}
    assert all(digest(v['path'])==v['sha256'] for v in frozenbind)
    for s in ss.values():source.bind(s)
    atomic_json(HERE/'run_result.json',{'status':'PASS_8_REAL_RG0_PILOTS_PENDING_UNIFIED_READER_QA_AND_CONTROLLER','tables':results,'rows':sum(r['rows'] for r in results.values()),'source_original_RG_streams':{str(k):v for k,v in source.reads.items()},'source_session':source.stats(),'source_table_RG_count':8,'duplicate_source_streams':0,'all_frozen_external_bindings_unchanged':True,'wall_seconds':time.monotonic()-start,'not_benchmark':True,'ru_maxrss':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'memory_unit':'macOS bytes;not hard RSS cap','stage5_signoff':None,'next_RG_authorized':False});event('all_pilots_complete',rows=sum(r['rows'] for r in results.values()),seconds=time.monotonic()-start)
if __name__=='__main__':main()
