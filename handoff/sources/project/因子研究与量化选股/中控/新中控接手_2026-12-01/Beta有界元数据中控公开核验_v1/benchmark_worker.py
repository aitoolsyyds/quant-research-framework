"""Public metadata-only child process; isolated RSS/CPU old vs bounded reader."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,time,resource,tracemalloc,importlib.util
from footer_reader import RawFooterReader
root=Path(sys.argv[1]);mode=sys.argv[2];passes=int(sys.argv[3]);files=sorted(root.glob('fixture_*.parquet'))
if mode=='old':
    old=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/sparse_spool.py');s=importlib.util.spec_from_file_location('old_sparse',old);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);reader=m.SpoolReader(files,metadata_cap=134217728)
else:reader=RawFooterReader(files,parsed_limit=4)
def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
tracemalloc.start();base=rss();wall=time.monotonic();cpu=time.process_time();samples=[];stopped=False
for k in range(passes):
    for i,p in enumerate(files):
        md=reader.metadata(p);assert md.num_row_groups==277
        if (i+1)%32==0:
            samples.append({'pass':k+1,'files':i+1,'RSS':rss(),'python_traced':tracemalloc.get_traced_memory()[0]})
            if rss()>943718400:stopped=True;break
    if stopped:break
result={'mode':mode,'files':len(files),'passes_requested':passes,'baseline_RSS':base,'peak_RSS':rss(),'RSS_delta':rss()-base,'python_traced_peak':tracemalloc.get_traced_memory()[1],'wall_seconds':time.monotonic()-wall,'CPU_seconds':time.process_time()-cpu,'safety_stop_900MiB':stopped,'samples':samples,'metadata_only':True,'body_reads':0}
result['reader']=reader.report()if mode!='old'else{'encoded_footer_bytes':reader.metadata_bytes,'parsed_objects_kept':len(reader.cache)}
Path(sys.argv[4]).write_text(json.dumps(result,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='samples'}),flush=True)
