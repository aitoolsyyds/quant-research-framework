"""Generated full continuation, postimport resume, no real data bodies."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import date,datetime,timezone
import json,math,tempfile,ast
import pyarrow as pa,pyarrow.parquet as pq
from continuation import run_consumption
from block_consumer import make_index,blocks
from support import sha
from runtime import IO,Memory,Boundary,RecoveryHold,Limit
HERE=Path(__file__).resolve().parent
checks={}
def check(k,v):checks[k]=bool(v);assert v,k
class StopAfterImport(Exception):pass

def fixture(root):
    c=json.loads((HERE/'recovery_contract.json').read_text());old=json.loads(Path(c['old_contract']['path']).read_text());months=[f'{2000+i//12}-{i%12+1:02}'for i in range(130)];clocks={m:datetime((2000*12+i+1)//12,(2000*12+i+1)%12+1,1,21,tzinfo=timezone.utc)for i,m in enumerate(months)};files=[]
    schema=pa.schema([('permaticker',pa.int64()),('date',pa.date32()),('price_index_return',pa.float64()),('return_status',pa.uint8()),('field_issue_mask',pa.uint16()),('assumed_available_at',pa.timestamp('ns',tz='UTC')),('v16_file_ordinal',pa.uint64())])
    for k in range(4):
        path=root/f'cache_{k}.parquet';parts=[]
        with pq.ParquetWriter(path,schema,write_statistics=False,compression='zstd')as writer:
            for i,m in enumerate(months):
                y,mo=map(int,m.split('-'));rows=[]
                for j in range(10):
                    rank=k*10+j;v=-.8 if rank==0 else(-.4 if i%2==0 else-.2)if rank==1 else.1
                    rows.append({'permaticker':k+1,'date':date(y,mo,j+1),'price_index_return':v,'return_status':0,'field_issue_mask':0,'assumed_available_at':clocks[m],'v16_file_ordinal':i*10+j})
                writer.write_table(pa.Table.from_pylist(rows,schema=schema));parts.append({'month':m,'row_group':i,'rows':10})
        files.append({'key':str(k),'bucket':k,'path':str(path),'bytes':path.stat().st_size,'mtime_ns':path.stat().st_mtime_ns,'sha256':sha(path),'partitions':parts})
    monthly=[]
    for native in [1,2]:
        rows=[]
        for i,m in enumerate(months[-120:],start=10):
            x=math.log(2)/(2 if i%2==0 else 1);rows.append({'permaticker':native,'month':m,'monthly_price_index_return_last_observed':3*x+2,'monthly_return_status':0,'endpoint_field_issue_mask':0,'assumed_available_at':clocks[m],'v16_bucket':native-1,'v16_file_ordinal':i})
        path=root/f'monthly_{native}.parquet';pq.write_table(pa.Table.from_pylist(rows),path);monthly.append({'bucket':native-1,'path':str(path),'bytes':path.stat().st_size,'sha256':sha(path)})
    target=root/'age.json';target.write_text(json.dumps([{'permaticker':1},{'permaticker':2}]))
    index,_=make_index(files);blockplan=root/'blocks.json';blockplan.write_text(json.dumps({'blocks':blocks(index)}));c['block_plan']={'path':str(blockplan)};c['limits']['parsed_metadata_objects']=2;c['clock']=clocks[months[-1]].isoformat();c['projection_manifest']={'fixture':'ARTIFICIAL_ONLY'};old['clock']=c['clock'];old['scope']=dict(old['scope'],targets=2,month=months[-1]);old['target_age_output']={'path':str(target),'sha256':sha(target)}
    return c,old,{'files':files},{'parts':monthly},clocks

def exercise(root,resume):
    c,old,projection,monthly,clocks=fixture(root);run=root/'newrun';run.mkdir();oldpending=root/'old_checkpoint.json';oldpending.write_text(json.dumps({'pending':'tail_1997-12'}));oldsha=sha(oldpending);payload=[p['path']for p in projection['files']]+[p['path']for p in monthly['parts']]+[old['target_age_output']['path']];baseline={'source':412526091,'derived':1048733317,'control':87580867};io=IO(HERE,run,[],payload,c['new_cumulative_IO_caps_proposed'],baseline);mem=Memory(c['memory_caps']);identity={'mode':'ARTIFICIAL','resume':resume}
    with io:
        io.authorized=True;boundary=Boundary(run,io,identity)
        if resume:
            def stop(_):raise StopAfterImport()
            try:run_consumption(c,old,projection,monthly,run,io,mem,boundary,clocks,stop)
            except StopAfterImport:check('clean_import_checkpoint_saved',boundary.pending is None and boundary.completed==['import_verified_projection'])
        else:report=run_consumption(c,old,projection,monthly,run,io,mem,boundary,clocks)
    if resume:
        snap=json.loads((run/'checkpoint.json').read_text());io=IO(HERE,run,[],payload,c['new_cumulative_IO_caps_proposed'],snap['used_upper_bound'])
        with io:
            io.authorized=True;boundary=Boundary(run,io,identity,True);report=run_consumption(c,old,projection,monthly,run,io,mem,boundary,clocks)
    label='resume_'if resume else'fresh_';check(label+'source_counter_not_reset',io.used['source']==412526091);check(label+'new_source_IO_zero',io.report()['this_attempt_measured_transfer']['source']==0);check(label+'old_pending_hash_unchanged',sha(oldpending)==oldsha);check(label+'threads2_actual',report['threads']=={'Arrow_CPU_threads':2,'Arrow_IO_threads':2})
    values=[]
    for p in (run/'beta_parts').glob('*/details.json'):values+=json.loads(p.read_text())
    check(label+'all_targets',{x['permaticker']for x in values}=={1,2});check(label+'literal_beta3_intercept2',all(abs(x['value']-3)<1e-10 and abs(x['intercept']-2)<1e-10 and x['window_observed_rows']==120 for x in values));check(label+'observer_actual_measurements',mem.max_table['active']>0 and mem.max_table['history']>0 and mem.peak_RSS>0);check(label+'parsed_cache_bound',report['reader']['parsed_highwater']<=2)
    return {'used_cumulative':io.used,'observed_RSS':mem.peak_RSS,'Arrow_pool':mem.peak_Arrow_pool,'table_nbytes':mem.max_table,'reader':report['reader'],'threads':report['threads']}
with tempfile.TemporaryDirectory(dir=HERE)as d:fresh=exercise(Path(d),False)
with tempfile.TemporaryDirectory(dir=HERE)as d:resumed=exercise(Path(d),True)
tree=ast.parse((HERE/'continuation.py').read_text());check('entry_imports_only_betas_from_old_engine',all(n.names[0].name=='betas'and len(n.names)==1 for n in ast.walk(tree)if isinstance(n,ast.ImportFrom)and n.module=='engine'));check('entry_has_no_project_or_pipeline_call',not any(isinstance(n,ast.Call)and isinstance(n.func,ast.Name)and n.func.id in ['project','pipeline']for n in ast.walk(tree)))
result={'status':'PASS','checks':checks,'count':len(checks),'fresh':fresh,'resumed':resumed,'real_data_body_reads':0,'real_Beta_values':0,'production_approved_gate_allow':'NOT_RUN','test_scope':'Privatepost-gateconsumptionfunction on4generatedclasses/130months/2targets; actualproductionbindingsremain576parts/16969classes/2590targets'}
(HERE/'public_continuation_result.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
