"""Actual G1 production run; source rowgroups once; output is reusable committed facts."""
from pathlib import Path
from datetime import datetime,timezone
import sys,json,platform,time
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.compute as pc
from schema_config import ROOT,G1,configuration,digest
from storage import initialize,SourceSession,run_table,read_facts,read_json,atomic_json,committed_parts

def log(event,**kw):
    row={'at_utc':datetime.now(timezone.utc).isoformat(),'event':event,**kw}
    with (ROOT/'operations.jsonl').open('a') as f:f.write(json.dumps(row,ensure_ascii=False)+'\n');f.flush()
    print(json.dumps(row,ensure_ascii=False),flush=True)
def main():
    specs=configuration();assert sum(specs[t]['source_rows'] for t in G1)==166526;assert sum(len(specs[t]['fields']) for t in G1)==64
    store=ROOT/'production';initialize(store,specs);session=SourceSession(4);results={};lookup={};start=time.time()
    atomic_json(ROOT/'environment.json',{'python':sys.executable,'version':sys.version,'pyarrow':pa.__version__,'pandas':pd.__version__,'numpy':np.__version__,'platform':platform.platform(),'no_dependency_install':True})
    atomic_json(ROOT/'code_at_run.json',{'code':[{'path':str(ROOT/n),'sha256':digest(ROOT/n)} for n in ['schema_config.py','kernel.py','storage.py','run_g1.py','verify.py']],'authorized_tables':list(G1),'source_rows_expected':166526})
    for t in G1:
        log('table_start',table=t,source_rows=specs[t]['source_rows']);results[t]=run_table(store,specs[t],session,native_lookup=lookup);log('table_result',table=t,**results[t])
        if t=='tickers':
            tickers=read_facts(store,t,fields=['ticker','native_security_id'],filters=[('table','=','stocks')]);rows=tickers.to_pylist();counts={}
            for r in rows:
                if r['native_security_id'] is not None:counts.setdefault(r['ticker'],set()).add(r['native_security_id'])
            lookup={k:next(iter(v)) for k,v in counts.items() if len(v)==1}
            atomic_json(ROOT/'native_lookup_scope.json',{'source':'committedG1tickers table=stocks exact snapshotnativekeys','unique_snapshot_labels':len(lookup),'ambiguous_labels_not_joined':sum(len(v)>1 for v in counts.values()),'metrics':'snapshotidentityonly,notstrictavailability','sp500':'candidateonly,notcertifiedhistoricalclass','relatedtickers_auto_merge':False})
    if any(r['status']=='COMPLETE' for r in results.values()):
        from verify import verify_g1
        verify_g1(store,session)
    else:log('completed_tables_reused_no_new_source_reads')
    resume_session=SourceSession(4);resume={t:run_table(store,specs[t],resume_session) for t in G1};assert not resume_session.read_counts
    counts={str(k[0])+'#rg'+str(k[1]):v for k,v in session.read_counts.items()};assert all(v==1 for v in counts.values())
    report={'status':'G1_COMPLETE_GLOBAL_CATALOG_PARTIAL_NOT_STAGE5_SIGNOFF','tables':results,'source_rowgroup_reads':counts,'source_data_rowgroups_read_total':sum(counts.values()),'all_G1_source_RG_read_at_most_once':True,'complete_checkpoint_resume_zero_source_RG_reads':True,'resume':resume,'wall_seconds':time.time()-start,'not_a_performance_benchmark':True,'global_status':read_json(store/'catalog.json')['status'],'other_tables':'NOT_BUILT','stage5_overall_signoff':None};atomic_json(ROOT/'run_receipt.json',report);log('G1_finished',rows=166526,source_RG_reads=sum(counts.values()),catalog_status=report['global_status'])
if __name__=='__main__':main()
