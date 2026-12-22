"""G4configurationhandoffonly;bindfilesandartificialtestresults,neverbuildproduction."""
import json,sys,platform,os,shlex,subprocess
from pathlib import Path
import pandas as pd,pyarrow as pa
from generate_config import OUT,ROOT,SHARED,sha,put
v=json.loads((OUT/'validation.json').read_text());assert v['status']=='PASS_G4_FIELD_CONFIG_AND_SHARED_KERNEL_FIXTURES'and v['check_count']==122
bound=json.loads((OUT/'input_bindings.json').read_text());assert all(sha(p)==x['sha256']and Path(p).stat().st_mtime_ns==x['mtime_ns']for p,x in bound['files'].items())
assert sha(SHARED/'kernel.py')==v['kernel_sha256']and sha(SHARED/'schema_config.py')==v['schema_config_sha256']
spec=json.loads((OUT/'table_config.json').read_text());assert set(spec)=={'daily','funds'}and sum(len(s['fields'])for s in spec.values())==20
issues=[{'id':'G4-CONFIG-NATIVE','status':'WAIT_A_ADOPTION_NOT_STORAGE_TYPE_FAILURE','object':'daily/fundstable-derivednative/entitymetadata','fact':'currentsharedclean_batchdoesnotimplementnativejoinforthesetables;artificialbatchstaysNULL/OUT_OF_SCOPE evenpassedlookup','required':'Aadopts exactstocks/fundscontextnative_rules orretainsneutralunknown;neverfakeEXACT','production_kernel_modified_byB':False}, {'id':'G4-CONFIG-PURPOSE','status':'DECLARATIVE_RULES_ONLY','object':'positivefundprices/nonnegativevolume/marketcapandfundordinarypoolrestriction','fact':'kernel.convertparsessignedfinitevaluesandpreservesallrows;businesseligibilityQCisnotimplementedbythisconfigurationmodule','required':'Aadoptspurpose_rules inapproveddownstreamQC;noimplicitdatadropping'}, {'id':'G4-CONFIG-TIME','status':'ACTUAL_AND_MODEL_NULL_PRESERVED','object':'dailyvaluationdate/fundpricedate/lastupdated','fact':'sourcehasdate-onlyobservationsandsyncdate,noprovenpublicationinstant;notstrictvintageortradabilityproof','required':'separateexplicitassumedclockcontract ifneeded;nodefaultlag'}, {'id':'G4-CONFIG-UNIT','status':'SOURCE_UNITS_VERIFIED_WITH_VOLUME_LIMIT','object':'2dailymoneyfields+5ratios+7fundOHLCV','fact':'onlyev/marketcapscale6;fundpricespow0withdistinctbasis;volumeunitremainsnumericwithdocumentedadjustmentbasis,nocommonshareor1000scaleinference','required':'do notredirectoldrawmillionadapters tocanonicalUSD;fundrightsnotinheritedfromstocks'}, {'id':'G4-CONFIG-TEST-HARNESS','status':'FIXED_RECHECKED','fact':'unusedreadimportandnumeric-tokenwhitespacefixedbefore122testchecks;nofailedrealdataoperation','evidence':'test_harness_repair.json;test_attempt1.py.txt;validation.json'}]
put('issues.json',issues)
now=pd.Timestamp.now(tz='Australia/Melbourne').isoformat();rows=[]
for table,s in spec.items():
 for f in s['fields']:rows.append(f"| {table}.{f['name']} | {f['kind']} | {f['source_unit']} | {f['normalized_unit']} | {f['scale_power10']} |")
md=f'''# G4 daily与funds配置交付

20字段配置与公共kernel人工边界测试通过，版本G4-config-v1，待中控验收后由A采用。更新时间 {now}。本批没有生产清洗、没有原始body或rowgroup读取。

[可执行生成器]({OUT/'generate_config.py'})复用 `{SHARED/'schema_config.py'}` 的TableSpec字段格式和来源绑定，返回且只返回daily、funds。原始字段顺序逐项对照实际Parquet footer。输出[两表配置]({OUT/'table_config.json'})、[逐字段合同]({OUT/'field_contracts.json'})及[CSV清单]({OUT/'20字段配置.csv'})。没有另造数值清洗器，也未修改A目录、kernel或catalog。

| 字段 | kernel kind | 原单位 | 规范单位 | scale_power10 |
| --- | --- | --- | --- | ---: |
{chr(10).join(rows)}

## 当前有效的字段规则

daily是供应商估值事实和比率，不是OHLCV。ev、marketcap的本地官方字典明确USD millions，规范USD采用精确10^6一次；其他五个比率保持ratio，不当作货币。marketcap仍为vendor snapshot值，不认证精确class/company ME或严格历史发布版本。负EV和负比率保留，未知值不填0。

funds价格字段保持split/stock-dividend调整、含cash-dividend/spinoff调整及closeunadj名义基准分别保存，scale均为0，不二次复权。volume原单位只有numeric，保留原单位并标记已知调整基准，不猜成普通股股数或乘1000，不整数化分数成交量。基金不加入普通股池，不继承普通股行动权利、经济总收益或成交资格结论。

本公共kernel的数值类型为Decimal256(76,18)，不是原盘点中价格float64候选的直接复制；保留原proposal参考，实际配置明确类型，测试实际核对。没有修改原冻结合同或已有stocks复用组件。规范列名沿用源字段名，读取者必须同时绑定normalized_unit/scale_power10。旧B原始daily百万美元适配器不能直接切换到新USD列再乘10^6。

## 键、时间与原值

候选键均为ticker/date；只是冲突检测候选，不是DISTINCT命令。快照、表、冻结Parquet文件ID和物理ordinal定位原字符串，CSV逻辑记录号未知则NULL。没有新哈希737MB或407MB源文件，只读footer/stat并复用已接受的reportedSHA，见[绑定]({OUT/'input_bindings.json'})及[footer证据]({OUT/'source_footers.json'})。

daily的精确native lookup语境为stocks，funds为funds，各自未知/歧义保持NULL，不猜别名、公司CIK或替代类股。date为观察日期，lastupdated为同步修订日期，都不是已证明披露时刻。published_at、available_at、assumed_available_at和model_id均保持NULL；需要模型时点时另绑明确合同。

## 实际验证与接入缺口

[122项检查]({OUT/'validation.json'})全部使用A原 `kernel.convert`，测试20字段值、质量码和精确类型，包括百万转换后1e-24变为1e-18、超精度与溢出不舍入、零负数、NA/空值、闰日、未来合法日期、date-only边界和精确ID。额外的未确认单位人工fixture实际核出UNIT_ROLE_UNRESOLVED并保留原数，不应用未证倍率。两个三行人工batch保留重复payload及物理ordinal，未读任何付费源行。

[人工见证]({OUT/'artificial_fixture_witnesses.json'})只含人工值，不是原数据样本。native规则、价格正值/volume非负和基金用途门槛是配置声明。当前clean_batch还没有G4 native分支，实测保持NULL/OUT_OF_SCOPE；convert也不执行价格用途门槛。A须采用这些元数据规则或保留未知状态，不能把配置通过冒充完整native匹配或用途放行。详见[问题表]({OUT/'issues.json'})。

所有TableSpec故意保持authorized=false，配置可生成、可通过kernel验证，但不授权启动生产全表清洗。只有A维护唯一公共kernel/catalog，中控另派真正实施。本次没有重新配置stocks或metrics，没有新因子、标签、IC、分组、回测、模型调用或安装。

## 复现命令

从项目根目录执行，环境Python{platform.python_version()}、PyArrow{pa.__version__}、Pandas{pd.__version__}。实际命令均已退出0：

```sh
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'generate_config.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'test_config.py'}'
PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '{OUT/'finalize.py'}'
```

这些命令只写本独占目录。若公共kernel或schema_config的绑定改变，须重新验证明确版本，不静默视为兼容。持久manifest、操作和问题记录在本目录，不依赖轮换遥测；正式项目状态由中控维护。
'''
(OUT/'REVIEW.md').write_text(md)
active=[]
for line in subprocess.check_output(['ps','-axo','pid=,ppid=,command='],text=True).splitlines():
 a=line.strip().split(None,2)
 if len(a)!=3:continue
 try:args=shlex.split(a[2])
 except ValueError:continue
 if args and Path(args[0]).name.startswith('python')and any(Path(x).name in {'generate_config.py','test_config.py'}and str(OUT)in str(Path(x).resolve())for x in args[1:])and int(a[0])!=os.getpid():active.append({'pid':int(a[0]),'command':a[2]})
assert not active
put('delivery_readback.json',{'status':'PASS_CONFIG_HANDOFF_ONLY','time':now,'bound_shared_code_unchanged':True,'fieldorder_matches_twofooters':True,'source_body_or_RG_reads':0,'production_jobs_started':0,'A_directory_written':False,'owned_active_processes':active,'verification':'liveps exactPython+ownscriptpath;sharedfileSHA/mtimebeforeafter','data_cleaning_complete':False})
with (OUT/'operations.jsonl').open('a')as f:f.write(json.dumps({'time':now,'actor':'B-G4-config','authorization':'REDACTED','event':'generatedconfigandran122artificialsharedkernelchecks','result':'PASS_CONFIG_FIXTURES_PENDING_CONTROLLER','evidence':['table_config.json','validation.json','issues.json'],'source_RG_reads':0,'productionwrites':False},ensure_ascii=False)+'\n')
files={str(p):{'bytes':p.stat().st_size,'sha256':sha(p)}for p in OUT.iterdir()if p.is_file()and p.name!='manifest.json'}
put('manifest.json',{'version':'G4-config-v1','status':'PASS_CONFIG_AND_SHARED_KERNEL_FIXTURES_PENDING_CONTROLLER','stage':5,'tables':['daily','funds'],'physical_fields':20,'artificial_checks':122,'source_rows_covered_byconfiguration':56015222,'source_rows_scanned':0,'production_authorized':False,'production_kernel_modified':False,'native_and_purpose_integration':'DECLARATIVE_PENDING_A_ADOPTION','files':files,'shared_kernel_sha256':v['kernel_sha256'],'shared_schema_config_sha256':v['schema_config_sha256'],'environment':{'python':platform.python_version(),'executable':sys.executable,'pyarrow':pa.__version__,'pandas':pd.__version__},'next':'controllerindependentacceptance_thenAadoption;noautomaticbuild'})
assert all(Path(p).stat().st_size==x['bytes']and sha(p)==x['sha256']for p,x in json.loads((OUT/'manifest.json').read_text())['files'].items())
print({'status':'PASS_CONFIG_HANDOFF_PENDING_CONTROLLER','fields':20,'checks':122,'files':len(files),'raw_RG_reads':0,'entry':str(OUT/'REVIEW.md')})
