from pathlib import Path
import json,hashlib,os,datetime
H=Path(__file__).resolve().parent;B=H.parent/'B_动态月度两项供给侧表_v38'
def sha(b):return hashlib.sha256(b).hexdigest()
def save(n,o):(H/n).write_text(json.dumps(o,ensure_ascii=False,indent=2)+'\n')
m=json.loads((B/'delivery_manifest.json').read_bytes());ledger=json.loads((H/'read_ledger.json').read_bytes());already={r['path']:r for r in ledger['reads']};bindings=[];publicreads=[]
for pin in m['files']:
 p=B/pin['relative_path'];st=p.stat();assert st.st_size==pin['bytes']
 if str(p) in already:
  r=already[str(p)];assert r['bytes']==pin['bytes'] and r['sha256']==pin['sha256'];method='reuse actual QA full-buffer hash'
 else:
  assert 'input_checkpoint/' not in pin['relative_path'] and p.name not in ['monthly_cells.parquet','native_counts.parquet','monthly_common_context.json']
  b=p.read_bytes();assert sha(b)==pin['sha256'];publicreads.append({'path':str(p),'bytes':len(b),'sha256':sha(b)});method='public/control hash only; never used as numerical oracle'
 bindings.append(dict(relative_path=pin['relative_path'],bytes=st.st_size,sha256=pin['sha256'],method=method))
s=json.loads((H/'checkpoint_schema.json').read_text())['schemas']
for text,required in [(s['reader_0'],['price_value: double','volume_value: double','volume_record_present: bool','volume_known: bool','month_index: int64','price_source_ordinal: int64','actual_published_at: timestamp[ns, tz=UTC]']),(s['reader_1'],['observed_count_lower: int64','observed_count_upper: int64','lower_source_ordinal: int64','lower_callback_clock: timestamp[ns, tz=UTC]'])]:
 for r in required:assert r in text
save('binding_and_schema_review.json',dict(status='PASS',all_frozen_members=len(bindings),bindings=bindings,additional_public_reads=publicreads,additional_public_bytes=sum(x['bytes'] for x in publicreads),typed_schema_checks=11,numeric_reopens=0,metadata_accounting='QA program and final binding reads exact; prior interactive public-code reads not syscall-metered, reported separately; no numeric interactive reads'))
r=json.loads((H/'result.json').read_text());save('execution_receipt.json',dict(PID=r['PID'],native_session=89612,native_exit=0,tool_completion_chunk='34a2bf',command='.venv-qlib/bin/python -B '+str(H/'qa.py')+' > '+str(H/'run.log')+' 2>&1',scope='Restoration supply only',source_numeric_bytes=r['numeric_bytes'],source_original68_reopens=0,output_factor_calls=0))
(H/'README.md').write_text('''B38月度恢复供给独立QA：PASS（供中控独立签收）。

逐键验证2590×38=98420价格及月量回调、presence/known/status、原值及NULL/0、原始与回调时钟、源ordinal/月定位；2590个观察月数上下界与provenance逐项一致。实际调用冻结sidecar_reader.load及bind，无build_supply或其verify函数作为oracle。预期由B38选定input_checkpoints独立构造，保留完整目标轴与38月格，不运行MomRev/MomVol。

新增人工反例涵盖合法0、source NULL/unknown/无记录、左界0与未知上界、未知role、重复/缺格及错误scope时钟。typed double/int64/bool/UTC ns时间类型已核。每个允许数值文件只开一次，6,396,326 bytes；原68输入0次。实际PID/exit及RSS见execution_receipt/result。所有89交付成员绑定通过；最后绑定复用已读数值hash，不重读数值。程序内和冻结公共读取可精确计量，前序交互公共代码查看未做系统调用字节遥测，不能把该账声称全进程OS IO。

限制：原准备过程/source QA沿用既有验收，未独立重证原68文件；calendar fallback采用已签合同的月轴，合法价格/量依赖时钟另与输入逐键核对，不声称日历重建已独立验证。观察count非IPO；price index非完整财富/名义价格。实际published仍NULL，assumed时钟不升级strict PIT。人工覆盖的unknown/合法零分支是否存在于本批实际数据以result为准。不验证因子公式或有效性。C41旧误读事件不在本批读取/关项范围。

前序一次rg路径拼写错误仅公共文件查找失败，无数值读取；随后纠正实际路径。无生产数据修订。
''')
files=[]
for p in sorted(H.iterdir()):
 if p.is_file() and p.name not in ['delivery_manifest.json','READY.json']:
  b=p.read_bytes();files.append(dict(relative_path=p.name,bytes=len(b),sha256=sha(b)))
save('delivery_manifest.json',dict(status='FROZEN_WAIT_CONTROLLER',scope='A50 B38 supply restoration independent QA only',files=files,source_manifest_sha256='19e1b7a5df9c73061f5b0df046ce6ba4faa5144144934a949f7f322ebdc95713',source_mutations=0))
b=(H/'delivery_manifest.json').read_bytes();save('READY.json',dict(status='FROZEN_WAIT_CONTROLLER',manifest_sha256=sha(b),files=len(files),numeric_reopens_during_freeze=0))
print(json.dumps({'manifest_sha256':sha(b),'files':len(files),'PID':r['PID'],'status':r['status'],'extra_public_bytes':sum(x['bytes'] for x in publicreads)}))
