from pathlib import Path
import bridge as b,json,hashlib,os,importlib.util
H=b.H
p=b.N/'B_阶段6统一调用_v18/output_handling.py';s=importlib.util.spec_from_file_location('b36out',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);sink=m.OutputRoot(H,64*1024**2)
req=b.pj(b.A/'requests162_targets5.json')['requests'];diff=[]
for r in req:
 s=b.SPECS[r['source_id']];fields=(s.get('source_entry')or{}).get('numeric_fields',['assets']);q=b.request(r['source_id'],r['security_id']);checks=dict(fields=set(fields)==set(r['required_fields']),source_version=q['source_version']==r['source_version'],project_version=q['project_version']==r['project_version'],period=r['period_id']==b.PERIOD,clock=b.BASE.aware(r['signal_at'])==b.BASE.aware(b.SIGNAL))
 if not all(checks.values()):diff.append(dict(source_id=r['source_id'],security_id=r['security_id'],checks=checks,input_required_fields=r['required_fields'],calculation_required_fields=fields,missing_input_fields=sorted(set(fields)-set(r['required_fields'])),extra_declared_input_fields=sorted(set(r['required_fields'])-set(fields)),input_source_version=r['source_version'],calculation_source_version=q['source_version'],input_project_version=r['project_version'],calculation_project_version=q['project_version']))
index=[]
for p,raw in b.PUBLIC.items():
 sha=hashlib.sha256(raw).hexdigest();local='public_metadata_checkpoint/'+sha+'.bin'
 if not(H/local).exists():sink.write_bytes(local,raw)
 index.append(dict(original_path=str(p),local_path=str(H/local),bytes=len(raw),sha256=sha,original_mtime_ns=p.stat().st_mtime_ns))
sink.write_json('public_metadata_checkpoint/index.json',index)
result=dict(status='DIAGNOSED_NO_PRIVATE_INPUT',PID=os.getpid(),actual_exit=0,differing_requests=len(diff),differing_sources=len({x['source_id']for x in diff}),differences=diff,private_payload_reads=0,public_metadata_bytes=sum(x['bytes']for x in b.PUBLIC_READS),source_basis='Current pinned D31/D32 specs and exact A45 frozen requests; no assert weakened')
sink.write_json('mapping_diagnostic.json',result);print(json.dumps({k:result[k]for k in['status','PID','actual_exit','differing_requests','differing_sources','public_metadata_bytes']}));print(json.dumps(diff[:4],ensure_ascii=False))
