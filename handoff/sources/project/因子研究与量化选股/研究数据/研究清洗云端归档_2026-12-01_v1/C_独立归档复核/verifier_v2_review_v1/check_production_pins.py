"""Actual production CLI negative pins; only metadata copies under C."""
from pathlib import Path
import json,subprocess
H=Path(__file__).resolve().parent
r=json.loads((H/'actual_local_result.json').read_text());base=r['actual_command'];results=[]
bad_manifest=H/'tampered_transport_fixture.json';bad_manifest.write_bytes(Path(base[base.index('--transport-manifest')+1]).read_bytes()+b'\n')
for label,flag,value in [('wrong_accepted_version','--transport-manifest-sha256','0'*64),('altered_manifest_bytes','--transport-manifest',str(bad_manifest)),('wrong_original_receipt_pin','--original-receipt-sha256','0'*64)]:
    argv=base[:];argv[argv.index(flag)+1]=value
    output=H/(label+'_receipt.json');root=H/(label+'_project')
    argv[argv.index('--output-receipt')+1]=str(output);argv[argv.index('--project-root')+1]=str(root)
    run=subprocess.run(argv,capture_output=True,text=True)
    assert run.returncode!=0 and not output.exists() and not root.exists()
    results.append({'test':label,'exit':run.returncode,'receipt_created':False,'project_created':False,'stderr':run.stderr,'argv':argv})
(H/'production_pin_negative_result.json').write_text(json.dumps({'status':'PASS_PRODUCTION_CLI_PIN_NEGATIVES','results':results,'actual_tar_body_reads':0},ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'status':'PASS_PRODUCTION_CLI_PIN_NEGATIVES','checks':len(results)},ensure_ascii=False))
