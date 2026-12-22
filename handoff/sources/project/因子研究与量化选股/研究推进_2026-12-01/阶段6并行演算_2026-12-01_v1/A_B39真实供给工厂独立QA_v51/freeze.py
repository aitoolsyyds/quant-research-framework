from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;P=H.parent;B=P/'B_D46真实供给工厂_v39';D=P/'D_REAL统一计算入口_v46'
def sha(b):return hashlib.sha256(b).hexdigest()
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
r=json.loads((H/'result.json').read_text());br=json.loads((H/'builder_result.json').read_text());ledger=json.loads((H/'read_ledger.json').read_text());bp=json.loads((B/'delivery_manifest.json').read_bytes());post=[]
# Public before/after bindings only: never hash any of the480 numeric inputs.
for pin in bp['files']:
 p=B/pin['relative_path'];b=p.read_bytes();assert(len(b),sha(b))==(pin['bytes'],pin['sha256']);post.append(dict(path=str(p),bytes=len(b),sha256=sha(b)))
for name in ['dispatcher.py','support.py','family_adapters.py','catalog.json','CODE_READY.json','delivery_manifest.json']:
 p=D/name;b=p.read_bytes();old=next(x for x in ledger['reads'] if x['path']==str(p));assert sha(b)==old['sha256'];post.append(dict(path=str(p),bytes=len(b),sha256=sha(b)))
assert sha((D/'delivery_manifest.json').read_bytes())=='aa885e2df4cec897113bc3643e7ccf1a4e99088c1394c7434f98b5ffcf59f818'
save('post_binding.json',dict(status='PASS',public_before_after=post,numeric_body_reads=0))
summary=dict(status='PASS_PUBLIC_FACTORY_PROTOCOL_AND_ARTIFICIAL_BUILDER_WIRING_ONLY',source_count=527,denominator=533,skip6=6,families=8,planned_input_count=480,planned_input_bytes=59717876,issues=[],actual_D46_protocol_requests=527,protocol_checks=r['checks'],builder_checks=len(br['checks']),numeric_body_reads=0,numeric_open_attempts=0,factor_calls=0,REAL_prepares=0,actual_processes=[dict(PID=r['PID'],exit=0,tool_chunk='a70fd8',script='qa.py'),dict(PID=br['PID'],exit=0,tool_chunk='041344',script='builder_probe.py')],metadata_accounting=dict(main_buffer_bytes=r['metadata_cached_bytes'],builder_buffer_bytes=sum(x['bytes'] for x in br['read_ledger']),post_binding_bytes=sum(x['bytes'] for x in post),interactive_public_code_views='not syscall-metered, bounded text/control only; not numeric inputs',cap_bytes=64*2**20),peak_RSS_main_bytes=r['RSS_peak_bytes'],real_pending=['Actual prepared bytes have not been supplied or decoded','Actual legacy Runtime constructors and mathematical classes were not executed','Actual restored input state and output comparison require later scoped REAL invocation'],limits=['8 selected fixed scopes, not arbitrary history or parameters','Artificial controls exercise literal REAL code branches but are not REAL evidence','History trusted checkpoint shape/class/proof and Beta277 references are reviewed from code, not actual restored numeric state','Original standalone acceptance remains unchanged; no effects/IC/labels'])
save('summary.json',summary)
(H/'README.md').write_text('''A51独立结论：公开协议与人工恢复接线PASS，等待中控签收。

实际使用冻结D46 dispatcher的header、scope、request、digest和validate_context，核527个请求；未使用B39自测API.header替身作为此部分证据。SupplyStore人工Arrow Decimal256/整数0/NULL、错误字节/hash、缺供给零隐式读取、共享解码均通过。八类四接口人工控制均通过；真实恢复_prepare八分支另外执行，复用原纯RealContext/B38 MonthlySupply，其余runtime和数学对象用独立人工替身，明确不算REAL prepare或数学调用。

480对象59,717,876B是后续输入计划，不是已读字节。与A49相比仅DYNAMIC34移除原monthly axes/NPZ，改用B38三个已签侧表；其余family输入pins保持。527source互斥、6skip不解除。末37 count/错误轴、ID、refs、signal拒绝与模块隔离已测。

静态复核八条真实恢复路径及实际函数签名：Price.context、Month.prepare(base,long)、Reference.parse+prepare、Age/FAM rows/qualification、Dynamic原leaf+侧表、Fiscal五原生SelectedFiscalContext、History精确class restore、Beta277月参考与64目标NULL格。未发现本公开范围内的实证阻断。恢复代码路径/签名检查不等真实对象已恢复；pickle实际类绑定、真实payload NaN/类型、派生runtime是否修改供给及真实RSS须后续授权运行检验，不预判通过。

运行：qa.py PID46971 exit0，660checks；builder_probe.py PID47320 exit0。数据body0，数学核0，效果0。日志/ledger/summary保留真实范围。先前交互公共文件查看未做OS字节遥测，不能声称完整进程IO已计量；脚本缓存和前后hash读取均单列，低于64MiB。冻结文件无改写，前后SHA一致。无新增服务或模型。
''')
files=[]
for p in sorted(H.iterdir()):
 if p.is_file() and p.name not in ['delivery_manifest.json','READY.json']:
  b=p.read_bytes();files.append(dict(relative_path=p.name,bytes=len(b),sha256=sha(b)))
save('delivery_manifest.json',dict(status='FROZEN_WAIT_CONTROLLER',scope='A51 Public protocol and artificial supply factory QA only',files=files,source_manifest_sha256='1c52ce032b4fec3c64b2996087296064b7c97f4a6916cca6a5ed68e0c0924527',D46_manifest_sha256='aa885e2df4cec897113bc3643e7ccf1a4e99088c1394c7434f98b5ffcf59f818',numeric_body_reads=0))
raw=(H/'delivery_manifest.json').read_bytes();save('READY.json',dict(status='FROZEN_WAIT_CONTROLLER',manifest_sha256=sha(raw),members=len(files)))
print('FROZEN',len(files),sha(raw),'builder_checks',len(br['checks']))
