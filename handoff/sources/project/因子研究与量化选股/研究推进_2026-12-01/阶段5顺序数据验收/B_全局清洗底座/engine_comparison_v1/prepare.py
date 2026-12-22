"""Exactlyfour original rowgroup reads,thenallengines onlyusepinnedlocalcache."""
import sys,os,json,time,platform,importlib.metadata as md,hashlib,subprocess
from pathlib import Path
import numpy as np,pyarrow as pa,pyarrow.parquet as pq,pyarrow.ipc as ipc,pandas as pd,psutil
sys.dont_write_bytecode=True
OUT=Path(__file__).resolve().parent;ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');SOURCE=ROOT/'因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01';DUCKSITE=SOURCE/'environment/.venv/lib/python3.12/site-packages';sys.path.append(str(DUCKSITE));import duckdb

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(OUT/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def writecache(name,table):
 path=OUT/'cache'/(name+'.arrow')
 with pa.OSFile(str(path),'wb')as sink:
  with ipc.new_file(sink,table.schema)as writer:writer.write_table(table,max_chunksize=16384)
 return {'path':str(path),'rows':len(table),'bytes':path.stat().st_size,'sha256':sha(path),'columns':table.column_names}
def main():
 if (OUT/'input_cache_manifest.json').exists():raise RuntimeError('Cachedsourcealreadyexists;neverreadsourceagain')
 (OUT/'cache').mkdir(exist_ok=True);dictionary=pd.read_csv(SOURCE/'field_dictionary.csv',keep_default_na=False).set_index(['table','indicator']);receipt=[];datasets=[];schemas={}
 loads={'cpu_count':os.cpu_count(),'loadavg':os.getloadavg(),'memory':psutil.virtual_memory()._asdict(),'top_processes':sorted([{'pid':p.info['pid'],'name':p.info['name'],'cpu_percent':p.info['cpu_percent']}for p in psutil.process_iter(['pid','name','cpu_percent'])],key=lambda p:p['cpu_percent'] or 0,reverse=True)[:10]}
 for name,take in [('fundamentals',16384),('holdings',122880),('tickers',74722),('descriptions',426)]:
  source=SOURCE/'clean'/(name+'.parquet');f=pq.ParquetFile(source);g=0;start=time.perf_counter();raw=f.read_row_group(g);n=len(raw);indexes=np.linspace(0,n-1,min(take,n),dtype='int64')
  selected=raw.take(pa.array(indexes));selected=selected.add_column(0,'source_ordinal',pa.array(indexes));datasets.append({'name':name,**writecache(name,selected)})
  specs=[]
  for col in raw.column_names:
   r=dictionary.loc[(name,col)];unit=r.unittype;kind='text';pow10=0
   if unit.startswith('date '):kind='date'
   elif unit=='Y/N':kind='bool'
   elif col=='permaticker':kind='native_id'
   elif unit!='text':kind='number'
   if unit=='USD millions':pow10=6
   if unit=='unit thousands':pow10=3
   specs.append({'name':col,'kind':kind,'power10':pow10,'source_unit':unit})
  schemas[name]=specs;receipt.append({'source':str(source),'row_group':g,'source_rows_read':n,'source_bytes':source.stat().st_size,'source_mtime_ns':source.stat().st_mtime_ns,'rowgroup_compressed_bytes':sum(f.metadata.row_group(g).column(i).total_compressed_size for i in range(len(f.schema_arrow))),'cached_rows':len(selected),'selection':'deterministiclinspacepositionsacrossrg0;notrandompopulationcoverage','read_seconds':time.perf_counter()-start})
 # Artificial hardcases neverreplaceoriginalobservations.
 vals=[None,'','NA','NaN','inf','-Infinity','NULL','None','-0','0.000','1.234567890123456789','1.2345678901234567890','1.2345678901234567891','1e-24','123456789012345678901234567890.125','1e60','1e-80','-25',' 7.5 ','1e3','9.223372036854775807e18','12.50','12.50']
 dates=['2020-02-29','2021-02-29','2020-01-01','2035-12-31','2020-13-01','','N/A']
 fixture=pa.table({'source_ordinal':np.arange(len(vals),dtype='int64'),'ticker':pa.array(['NA' if i%2==0 else 'NULL' for i in range(len(vals))]),'money':pa.array(vals,type=pa.string()),'units':pa.array(vals,type=pa.string()),'ratio':pa.array(vals,type=pa.string()),'date':pa.array([dates[i%len(dates)]for i in range(len(vals))]),'flag':pa.array([['Y','N','','TRUE','NA'][i%5]for i in range(len(vals))]),'native_id':pa.array([['196290','196290.5','True','１９６２９０','0','9223372036854775808','001'][i%7]for i in range(len(vals))]),'public_at':pa.array([['2020-01-01T00:00:00Z','2020-01-01T00:00:00+10:00','2020-01-01T00:00:00','',None][i%5]for i in range(len(vals))])})
 fixture=pa.concat_tables([fixture,fixture.slice(len(fixture)-1,1).set_column(0,'source_ordinal',pa.array([len(fixture)],type=pa.int64()))])
 datasets.append({'name':'artificial_hardcases',**writecache('artificial_hardcases',fixture),'artificial':True});schemas['artificial_hardcases']=[{'name':c,'kind':k,'power10':p,'source_unit':'fixture_only'}for c,k,p in [('ticker','text',0),('money','number',6),('units','number',3),('ratio','number',0),('date','date',0),('flag','bool',0),('native_id','native_id',0),('public_at','clock',0)]]
 put('input_cache_manifest.json',{'version':'engine-comparison-v1','original_rowgroups_read':4,'limit':4,'source_receipts':receipt,'datasets':datasets,'schemas':schemas,'all_further_runs_cache_only':True,'same_input_for_all_engines':True,'raw_paid_rows_external_transfer':False})
 versions={p:md.version(p)for p in ['pandas','pyarrow','psutil']};versions['duckdb']=duckdb.__version__;versions['duckdb_module_path']=duckdb.__file__
 try:import polars;versions['polars']=polars.__version__
 except ImportError:versions['polars']='NOT_AVAILABLE_IN_CHECKED_EXISTING_RUNTIMES'
 put('environment.json',{'python':sys.executable,'python_version':platform.python_version(),'platform':platform.platform(),'versions':versions,'existing_duckdb_site_added_readonly':str(DUCKSITE),'no_dependency_installed':True,'load_before':loads,'source_scope':'4rowgroupsONLY;cachedthenallrunsreuse','checked_runtimes':['project.venv-qlib','board.venv','systemPython3.12','HomebrewPython3.15','sourceenvironment.venv'],'polars_notinstalled_no_attemptedinstall':True})
 put('claim_and_protocol.json',{'claim_before_measurement':'Onlysemanticallyequivalentconversion+Parquetwrite+fullreadbackvalidationmayhavecomparedendtoend medians onthisboundedcachedsuite;nofull204m-extrapolatedwinner','frozen_contract_unchanged':True,'strict_mode':'allnumbersDecimal256(76,18) afterdeclaredunitpowers,exactornullwithreason','layered_candidate':'Decimal128(38,18) commonpath+exactDecimal256widecellsidecar;mustreconstructstrictoutputexactly;proposalonly','repetitions':5,'interleaving':'balancedperroundengineorder,eachschemafamily','measure':'cacheload+actualconvert+write+readback+allvalue/flag/keyequality;libraryimportsoutside;freshworkers;warmupseparate','precision_native_limit':'DuckDBmax38;Polarsifavailablemax38;cannotpretendnative76support;SQLcandidateexplicitArrowwidefallback','preserve_all_rows':'includinglegitimatepayloadduplicates;source_ordinalneverdeduplicated','source_raw_strings':'inlinepreservedincandidateoutputsforcomparison','actual_public_at':'naiveclockinvalid,no timezoneguess;realunknownactualNULL','thread_candidates':[1,2],'write':'ZSTDlevel3;65536rowsRG;sameallengines','failure_policy':'recordanddisqualifysemanticfailures,nospeedwinnerforrejection','memory':'sampleRSSwithinmeasuredregionandru_maxrsswholesubprocess;reportbasis','benchmark_skill':'benchmark-checklist read;profileoutsidereportedruns;loadrecorded;5interleavedrequired'})
 print(json.dumps({'cached_datasets':[(d['name'],d['rows'],d['bytes'])for d in datasets],'original_rowgroups_read':4,'duckdb':duckdb.__version__,'polars':versions['polars']},ensure_ascii=False))
if __name__=='__main__':main()
