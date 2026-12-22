"""Metadata/footer only. Never opens a Parquet RG or any column values."""
from pathlib import Path
import json,hashlib,datetime,collections
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;D=H.parent/'D_收入研发共享输入_v22'
def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def main():
 c=json.loads((D/'input_contract.json').read_text());listed=json.loads((D/'cache_files.json').read_text())['files'];grouped=collections.defaultdict(lambda:dict(files=0,bytes=0));sample={}
 for r in listed:
  p=Path(r['path']);assert p.stat().st_size==r['bytes'];key=p.parent.name if p.parent.name in ['facts','quality']else p.name;grouped[key]['files']+=1;grouped[key]['bytes']+=r['bytes'];sample.setdefault(key,p)
 footers=[]
 for key,p in sample.items():
  f=pq.ParquetFile(p);footers.append(dict(kind=key,path=str(p),rows=f.metadata.num_rows,rowgroups=f.metadata.num_row_groups,schema=[dict(name=z.name,type=str(z.type))for z in f.schema_arrow],metadata_serialized_size=f.metadata.serialized_size,RG_decodes=0))
 checkpoint=json.loads((D/'checkpoint.json').read_text());counters=checkpoint['counters']
 save('metadata_budget.json',dict(status='PROVISIONAL_METADATA_ONLY_WAIT_D_READY_AND_EXACT_CONTROLLER_QA',at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),mutable_D_input_contract=pin(D/'input_contract.json'),mutable_D_cachelist=pin(D/'cache_files.json'),D_READY_observed=(D/'READY.json').exists(),listed_files=len(listed),selected_cache_file_bytes=sum(r['bytes']for r in listed),groups=dict(grouped),sampled_footers=footers,sampled_footer_opens=len(footers),file_body_hashes=0,RG_or_column_reads=0,qualification_months=c['months'],D_reported_extraction_counters=counters,counts_are_D_reports_not_C_body_verification=True))
 print(json.dumps(dict(status='METADATA_ONLY',files=len(listed),bytes=sum(r['bytes']for r in listed),footer_opens=len(footers),RG_decodes=0,paid_column_values_read=0),ensure_ascii=False),flush=True)
if __name__=='__main__':main()
