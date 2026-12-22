from pathlib import Path
import ast,importlib.util,json,hashlib,fcntl
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;source=BASE/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_bounded_original_phase',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE;raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert code.count(old)==1;exec(compile(code.replace(old,'cap=1<<30'),str(source)+':oneGiB_monthly_inputs','exec'),vars(s))
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 with (HERE/'writer.lock').open('x') as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);release=json.loads((HERE/'RELEASE.json').read_bytes());done=[]
  for bucket in range(1,64):
   if bucket in {27,30}:continue
   for ref in release['pins']:assert pin(Path(ref['path']))==ref,'MONTHLY_INPUT_SOURCE_DRIFT'
   task=f'bucket{bucket:02d}';s.phase(task,'prepare');s.phase(task,'check');accept=HERE/'runs'/task/'ROOT_INPUT_ACCEPTANCE.json';record=json.loads(accept.read_bytes());done.append(dict(bucket=bucket,acceptance=pin(accept),extension_rows=record['extension_rows'],volume_rows=record['volume_rows']))
   tmp=HERE/'PROGRESS.tmp';tmp.write_text(json.dumps(done,ensure_ascii=False,indent=2));tmp.replace(HERE/'PROGRESS.json')
  (HERE/'TERMINAL.json').write_text(json.dumps(dict(status='REMAINING61_ORDINARY_BUCKET_SHARED_MONTHLY_INPUTS_PREPARED_AND_VERIFIED_NOT_FACTORS',buckets=len(done),extension_rows=sum(x['extension_rows'] for x in done),volume_rows=sum(x['volume_rows'] for x in done),efficacy_authorized=False,effects=False),indent=2))
if __name__=='__main__':
 try:main()
 except BaseException as e:(HERE/'FAILURE.json').write_text(json.dumps(dict(exception=repr(e),effects=False),indent=2));raise
