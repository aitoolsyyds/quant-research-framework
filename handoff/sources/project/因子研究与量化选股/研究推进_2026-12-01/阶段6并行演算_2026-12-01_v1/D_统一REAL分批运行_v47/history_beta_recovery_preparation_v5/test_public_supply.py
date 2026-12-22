"""SYNTHETIC byte supply/durability and static finalization only; no REAL math."""
from pathlib import Path
import json,ast,os,resource
import runner_history_beta_v5 as r
H=Path(__file__).resolve().parent
root=H/'synthetic_supply_run1';root.mkdir(exist_ok=False)
factory=r.load_module('d47_v5_public_store',H.parent.parent/'B_D46真实供给工厂实结构修正_v42_2/context_factory.py')
output=r.load_module('d47_v5_output',H.parent.parent/'B_阶段6统一调用_v18/output_handling.py')
checks=[]
def ck(n,ok):
 assert ok,n;checks.append(n)
f=root/'synthetic.json';f.write_bytes(b'{"synthetic":true,"zero":0}')
pin={'path':str(f),'bytes':f.stat().st_size,'sha256':r.sha(f.read_bytes())}
store=factory.SupplyStore({'families':{'SYNTHETIC':{'inputs':[pin]}}})
run=r.Run(root/'receipt',output.OutputRoot,1024**2)
supply=r.Supply(store,on_read=lambda n,p,item:run.write(f'read_{n}.json',r.dumps({'path':p,**item})))
supply.give(pin);supply.give(pin)
ck('one source open',len(supply.ledger)==1 and supply.ledger[str(f)]['opens']==1)
ck('one samebuffer supply',supply.bytes==pin['bytes'])
ck('validated receipt durable',json.loads((root/'receipt/read_1.json').read_text())['sha256']==pin['sha256'])
ck('decoded exact zero',store.value(pin)['zero']==0)
try:raise RuntimeError('SYNTHETIC_STOP_AFTER_SUPPLIED')
except RuntimeError as e:run.write('failure.json',r.dumps({'error':str(e)}))
finally:run.write('source_final.json',r.dumps(supply.ledger))
ck('failure kept', (root/'receipt/failure.json').exists())
ck('final ledger kept',json.loads((root/'receipt/source_final.json').read_text())[str(f)]['bytes']==pin['bytes'])
source=(H/'runner_history_beta_v5.py').read_text();tree=ast.parse(source)
main=next(x for x in tree.body if isinstance(x,ast.FunctionDef)and x.name=='main');fin=next(x for x in main.body if isinstance(x,ast.Try)).finalbody
names={a.value for x in fin for a in ast.walk(x)if isinstance(a,ast.Constant)and isinstance(a.value,str)}
for name in ['source_read_ledger_final.json','control_read_ledger.json','final_status.json']:ck('main finally '+name,name in names)
ck('catchable signal evidence',"SIGNAL_RECEIVED:"in source and 'signal.SIGTERM'in source and 'signal.SIGINT'in source)
ck('perfile supplied callback','if self.on_read:self.on_read'in source)
ck('perfamily ledger before checkpoint',source.index("run.write('ledgers/'+batch+'_supplied.json'")<source.index("run.checkpoint(batch,'supplied'"))
p=json.loads((H/'run_plan_history_beta_v5.json').read_text())
ck('execution not released',p['real_execution_released']is False)
ck('clock patch pending only',p['pending_clock_proposal']['status'].startswith('NOT_ADOPTED')and not any(x['path']==p['pending_clock_proposal']['pin']['path']for x in p['code_pins']))
ck('3 exact source ids',len(p['source_ids'])==len(set(p['source_ids']))==3)
ck('344 exact accepted inputs',len(p['inputs'])==344 and sum(x['bytes']for x in p['inputs'])==27646151)
ck('no computed-history source','prepared_native_input.pkl.gz'in [Path(x['path']).name for x in p['inputs']])
result={'status':'PASS_PUBLIC_PREPARATION_ONLY_NOT_REAL_RUN','PID':os.getpid(),'actual_exit':0,'checks':len(checks),'names':checks,'synthetic_bytes_read':supply.bytes,'REAL_body_reads':0,'mathematical_calls':0,'clock_proposal_active':False,'RSS_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'limits':'Synthetic exception tests receipt primitives; actual main finalization is static AST checked. SIGKILL/power loss cannot guarantee final writes.'}
(H/'public_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'PID':result['PID'],'checks':len(checks),'actual_exit':0,'REAL_body_reads':0}))
