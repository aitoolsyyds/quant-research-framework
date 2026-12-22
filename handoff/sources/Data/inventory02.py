"""Write one immutable A02 inventory of data roles, local code and provenance under Data."""
from health02 import *
from bridge02 import PROOF,WIRE
from datetime import date
import re
from collections import defaultdict
HERE=DATA
F=MVP/'Framework'
B=ROOT/'Windows-BusinessQuant/BQ-03'
CHECK='6230bee1d52232dc5b573ea0ad294873af3f065b318fcb721d311512a3fbcb04'
C_LIST='b0d660e37cbf491e583b1eb47542429da518756c4d18a7222d40d14f21bbeb2f'
SPECS='9c8ab1399ae2034995f382a0985a4a51ead96eb4ab519b43d4b18ed36fb7e632'
GROUPS=[
 ('02 范围和恢复','已实现','原文、会话和版本单列。旧代码暂停。','00-checklist-received.json 02-goal-progress.md 02-scope-v1.md reference-01-79c740d8.md goal-progress-v2.json 02-进度增补.md'),
 ('本机说明与交接','已实现','按版本阅读。新说明优先，旧记录按原状态保留。','README.md data.md B04-用途与缺件.md data-交接增补.md current-handoff.md personal-handoff.md diagnostics-handoff.md sec-handoff.md risk-handoff-v2.md'),
 ('订阅与使用','缺证','核对许可有效范围。声明不能推定续期、排名、自动或分发权。','entitlement-evidence.json entitlement-personal.json provider-boundary.json personal-scope.json'),
 ('目录与日历合同','仅隔离已验','按当次收件和常规时段处理。目录无历史资格，假期无交易或调度授权。','directory-policy.json directory02.py fresh02.py currentplan02.py session-scope.json yearend02.py session-extension.json'),
 ('历史诊断发布','仅隔离已验','临时目录中断、重启、改件、撤回、重复刷新。无信号。','current.json prepare.py handoff.py leaf02.py exercise.py refresh02.py verify_01.py readback-01.json'),
 ('历史逐键和财报缺件','仅隔离已验','代码复用、同码证券、复权、财报时钟、零量及版本。不得删股重排。','source02.py diagnose02.py fiscal02.py versions02.py windows02.py readback-diagnostics-01.json'),
 ('SEC 原件','仅隔离已验','排除同码债券，金额和上下文复验，受理不能代替可用。','sec-scope.json edgar02.py edgar_view.py verify_sec02.py readback-sec-01.json'),
 ('个人存档核对','仅隔离已验','原件公式核对。仅有效订阅期本人本机，非选股。','archive02.py archive_view.py readback-personal-01.json'),
 ('同批回执','仅隔离已验','验证同一任务、版本、分母和状态。尚无信号可接收。','joint-01.json joint02.py reconcile02.py receiver02.py readback-risk-v2-01.json'),
 ('旧风险证据','待接通','仅历史回执。01 工作版已变。现行复验用 riskv2_02.py 和归档同摘要规则。','risk02.py risk-evidence.json'),
 ('风险和成交量','仅隔离已验','断种子、错单位、迟到、分数股和科学记数法。实际风险时钟未核。','riskv2_02.py risk-evidence-v2.json volume02.py volume-check.json volume-scope-v1.json bridge02.py readback-B04-01.json'),
 ('B01 B02 B04','缺证','逐键缺件核对已验。缺合格许可、身份、首收、行动和当前行情。','anchors02.py gate02.py windowproof02.py'),
 ('本机核对','仅隔离已验','只读检查。故障可见且可恢复。实源延迟、限额和正式服务未验。','Verify-Data.cmd health02.py test_health02.py health-tests.json'),
 ('A02 工具','已实现','状态只限本次摘要，变化另验。','inventory02.py')]
MAPPING={f:(group,status,text) for group,status,text,files in GROUPS for f in files.split()}
FOLDERS={'directory':('当次目录原件','仅隔离已验','描述文件生成与实际收件，无可交易资格。'),
'calendar':('交易所日历原件','仅隔离已验','常规时段和节假日，不能保证盘中变更。'),
'assessment':('分线缺件','缺证','四个不发行裁定，仅追溯缺口。'),
'tests':('隔离故障回执','仅隔离已验','临时目录路径变化，未改数据版本。'),
'manual':('人工核对回执','仅隔离已验','重复复验保留初始回执。')}
for role,label in OPTIONS.items():
    FOLDERS['releases' if role=='historical' else role]=(label,'仅隔离已验','仅支持对应 manifest 限定用途。B05 按首次实际接收及各次刷新复核。')
def add_inputs(pins,category,master,groups):
    for key,h in pins.items():
        require(master.setdefault(key,h)==h,'conflicting shared source '+key)
        groups[key].add(category)
def external(doc):
    if doc.startswith('project/'):return '项目代码或范围','受原业务限制'
    if '/Windows-MVP/Framework/' in doc:return '01 回执与存档','仅当次程序和用途'
    if '/Windows-MVP/Data/' in doc:return '02 程序或上游证据','见对应用途'
    if '/Windows-MVP/Handoff/' in doc:return '旧新会话原文与断点','原工作暂停'
    if '/Windows-BusinessQuant/' in doc:return '03 验收状态','未接入'
    if '/SEC/' in doc or 'SEC' in doc or '原始申报' in doc:return '原报或提交参考','受理时间和首收分列'
    if any(k in doc for k in ('Sharadar','02_标准化数据','市场时间版本影响','证券历史区间','20261216-watch')):return '存档或收件来源','未知首收，限许可核对'
    if 'calendar' in doc.lower() or 'XNAS_alias' in doc:return '交易日历','仅时钟参考'
    return '原档、证据或冻结依赖','按原用途。未授排名'
def audit():
    personal_checks()
    src=Sources()
    checklist=PROJECT/'05_数据与运行支撑/项目地图'
    src.pin(checklist/'MVP执行清单.md',C_LIST)
    src.pin(checklist/'MVP需求与验收.md',SPECS)
    src.pin(MVP/'Handoff/02-goals.json','a36eb6ee1d4a3695655b0b8c0527d03f14121ba6855b858329714269b9f19671')
    src.pin(MVP/'Handoff/02-archive/index.json','a6f7c7538db0e937b9a00ef1a2b1f480f8c1811c090555a236452a8ec00c53c7')
    src.pin(F/'A02-文件盘点-v3.md','7549d00aba1175247a65021686416e2fd40ce67f46448da6b19205f8a0020cf4')
    src.pin(F/'Start-Research.cmd','00b7543ae768ca1d08f27f54c70af7233cbe774bca442c0143dfe34e74344275')
    bq=src.read(B/'当前回执.json','821854357389066e925b80875b3b48eb362a1765cd7629c36050468b463a4974')
    sums=src.pin(B/'SHA256SUMS','7d8028cdb9b856c0cbb75e573bda38a85a96d7f30c7497684d0560120f54bd00')
    bitems=sums.read_text().splitlines()
    require(len(bitems)==30 and not bq['integrated'] and not bq['handoff_sent'],'03 status changed')
    for line in bitems:
        h,n=line.split('  ',1)
        src.pin(check_path(B/n,B),h)
    confirm=src.read(F/'01-b04-6230bee1d52232dc.json',CHECK)
    old=src.read(F/'01-b04-6a65f5877f192942.json',PROOF)
    new=src.read(DATA/'volume-check.json',WIRE)
    require(old['manifests']==confirm['manifests'] and confirm['assessed']==4 and confirm['issued']==0 and
      not any(confirm[k] for k in ['signal','rank','current']) and confirm['volume']==WIRE,'04 status')
    for lane,group in confirm['summary'].items():
        row=dict(group)
        require(row.pop('wire')==new['lines'][lane]['original_and_wire_digest'] and row==old['summary'][lane],'wire misattribution')
    cal=src.read(F/'01-calendar-7059ea903acf8cb4.json','7059ea903acf8cb4059f27012f9668e4f6453fa9603840e725d995de5b2c9894')
    cal_doc=src.read(DATA/'session-extension.json',cal['source'])
    require(cal['source']==ADDITIONAL['跨年计划日历'][1] and cal['anchor']==cal_doc['anchor'] and cal['calendar_only']
             and not cal['scheduled'] and not cal['signals'] and cal['checked']==len(cal_doc['plans'])==9 and
             sorted(cal['filled'])==sorted(k for k,v in cal_doc['plans'].items() if v['prior_gap']),'calendar confirmation')
    require(cal['program']=='ecdd91d8f19e299762522c61cfe89e6ef076028e5f0a91dea99d0607d4733443','independent clock code')
    recent=src.read(F/'01-risk-receipt-3080b617fe01e82a.json','d12b989b2a80304d620f202069c2b712fe03b891756011b212d6082193e90165')
    require(recent['state']=='arithmetic_only' and recent['evidence']==RISK_V2 and
       recent['program']['share_units.py']==confirm['units'] and recent['program']['audit_b04.py']==confirm['program'],'receiver code')
    for name,key in recent['program'].items():src.pin(F/'events/versions'/key,key)
    serialized=dict(state='not_issued',proof=CHECK,issued=0,assessed=4,lines={
           k:{a:v[a] for a in ('cells','fractional','scientific','zero')} for k,v in confirm['summary'].items()})
    digest_gap=sha(encode(serialized)[:-1])
    acknowledgments={}
    for h in ['40a3f05312c7e0a4eb95d6fa0bc25ea941edd0f9f5b47407b973dfb63e616c79',
            'caec8cd418fbf2799f27e230364c7f316e53f9d9a9b8df56bb48a911cb8bcad4',
            'be111dc838ff5920900ea3800575ba251811fcff1ebec9b4bad1657dc5ab2663',
            '7fa777644265d0e30d244140eae6fec3e1f63db9585d6c4feab74ba43f220cc4']:
        ev=src.read(F/'events'/(h+'.json'),h)
        require(ev['gap_digest']==digest_gap and ev['status']=='verified' and ev['trigger']=='manual' and ev['version_key']==recent['version'] and
            ev['code']==recent['program'] and ev['task']==recent['task'] and ev['risk_review']['evidence']==RISK_V2,'gap receipt')
        require(all(v['selection']=='unavailable' for v in ev['research_meta'].values()),'rank authorization changed')
        acknowledgments[ev['checked']]=h
    require(len(acknowledgments)==4 and all(k in acknowledgments for k in recent['refresh']),'recheck events')
    recent_proof=dict(task=recent['task'],user_interface_version=recent['version'],event_hashes=acknowledgments,reviewed=serialized,
         event_gap_digest=digest_gap,calendar=cal)
    joint=src.read(DATA/'joint-01.json',JOINT)
    receipts=joint['prior']|joint['receipts']
    master={}
    uses=defaultdict(set)
    releases={}
    for role,h in PINS.items():
        base=DATA if role=='historical' else DATA/role
        entry=base/'current.json'
        pointer=src.read(entry,digest(entry))
        man=src.read(base/pointer['manifest'],h)
        live=check_current(base,h,False) if role=='historical' else checked(role,h,False)
        require(man==live and receipts[role]['sha256']==h and len(receipts[role]['events'])==4 and not any(man['permissions'].values()),'purpose')
        add_inputs(man['sources'],role,master,uses)
        releases[role]=dict(entry=str(entry.relative_to(DATA)),manifest=pointer['manifest'],batch=man['batch_id'],
           pin=h,entry_sha256=digest(entry),published_at=man['published_at'],sources=len(man['sources']),purpose=man['allowed_uses'],
           class_check=man['quality'],receiver_task=receipts[role]['task'],readbacks=receipts[role]['events'],
           post_status='archive reference only' if role=='personal' else 'diagnostic_only',signal_available_at=None)
    require(len(master)==148,'published dependencies')
    for n,(base,mode,h) in PROOFS.items():
        proof=src.read(base/'manifest.json',h)
        require(confirm['manifests'][base.name]==h and set(proof['allowed_uses'])=={'local_gap_review'},'incorrect purpose')
        add_inputs(proof['inputs'],mode+'_blocked',master,uses)
    for n,(f,h,field) in ADDITIONAL.items():
        extra=src.read(DATA/f,h)
        add_inputs(extra[field],n,master,uses)
    for f,h in [('volume-check.json',WIRE),('readback-B04-01.json','1042abcc0a27006419462098e8be23fb6713d69e43d1f3c091a525410f314cfd'),
                ('health-tests.json','e7626995d34dcdd61a9f35cea697ee6fccca189ce83cf82908da44254244860a')]:
        add_inputs(src.read(DATA/f,h)['inputs'],f,master,uses)
    add_inputs(src.pins,'A02',master,uses)
    verify_sources(master)
    records={}
    for p in sorted(DATA.rglob('*')):
        require(not p.is_symlink(),'symlink')
        if not p.is_file():continue
        x=p.relative_to(DATA)
        if str(x) in {'.work.lock','A02-文件盘点.md','A02-文件盘点.json'}:continue
        check_path(p,DATA)
        desc=MAPPING[str(x)] if len(x.parts)==1 else FOLDERS[x.parts[0]]
        if p.suffix=='.py':compile(p.read_bytes(),str(p),'exec')
        if p.suffix=='.json':json.loads(p.read_bytes())
        records[str(x)]=dict(sha256=digest(p),bytes=p.stat().st_size,group=desc[0],status=desc[1],limitations=desc[2])
    basis={}
    for k in sorted(master):
        label,limits=external(k)
        basis[k]=dict(sha256=master[k],source=label,scope=limits,used_by=sorted(uses[k]))
    return dict(schema='02-inventory/1',version='20261222.1',checklist=C_LIST,requirements=SPECS,applicable='local individual data evidence only',
        latest_receipt=recent_proof,scope_01=CHECK,scope_02='1042abcc0a27006419462098e8be23fb6713d69e43d1f3c091a525410f314cfd',file_count=len(records),
        source_count=len(basis),release_inputs=148,files=records,dependencies=basis,releases=releases,automatic=False,signal=False)
def write_table(doc):
    head="""# A02 数据文件与来源逐项盘点

2026-12-22 v1。仅限当前隔离研究版本。本表盘点支持的功能、原件和待证条件。项目主业务未启用。详细的逐来源 SHA-256、文件、受影响用途、接收任务与事件见 [机器可读清单](A02-文件盘点.json)。[01 主系统与隔离差异](../Framework/A02-文件盘点-v3.md) 由接收端维护。

| 入口 | 本版用途 | 状态与缺件 | 最近反例 |
|---|---|---|---|
| current.json | 开发段原池、观察与交易日历 | 仅隔离已验，无当期或历史信号 | 过期、撤回、字段被替换、池内键互换 |
| sec/current.json | 2020 原始申报与 10 个金额 | 仅隔离已验，受理不代替首次可用 | 同码债券、修订版、币种或会计期间不符 |
| diagnostics/current.json | 身份线索、OHLCV、权益、原始报表与时钟 | 仅隔离已验，无当时已核完整资格 | 股类冲突、零量、版本差异、无首收 |
| personal/current.json | 有效订阅期间本人本地的两家公司四窗口 | 仅隔离已验，缺信号许可 | 单位、头尾互换、字段与原件变化 |
| current_check/current.json | 目录和存档收件新鲜度 | 仅隔离已验，行情回执过期 | 目录事后到件，字段变化不可直接判转板 |
| assessment | 两线历史与当前缺件 | 缺证，均未发行，候选数未知 | 空榜假阳性、撤回、信号时间伪填、错时区 |
| B04、B05 真实排名 | 01 需按独立批次授权 | 待接通，历史与当前各 0/2 | 版本、明细归属、单位、完整性任一变化重验 |
| 正式更新 | 仅本机手动复核与隔离故障测试 | 缺证，供应商额度和启动条件未核，未授权正式启用 | 缺件后恢复、临时撤回、进程退出、退避与离线 |

## 证据和影响范围

- [字段定义](diagnostics/releases/data02-diagnostics-cfec276c9e231d0b0e32d493/fields.json) 给出单列单位、来源和规则。历史 2015–2020 只核两时点，2021 起收益封存。历史回放与当前分开。首收或首次公开无证为空，文件时间不替代可得时间。
- [跨年计划](session-extension.json) 和 [01 回读](../Framework/01-calendar-7059ea903acf8cb4.json) 对齐 9 个仅供核验的边界。年度常规时段来自 [Nasdaq 官方交易日历](https://www.nasdaq.com/market-activity/stock-market-holiday-schedule)。延长时段和报价归属另验，不延伸旧冻结日历文件。
- [订阅确认](entitlement-personal.json) 与 [来源边界](provider-boundary.json) 区分本机检查、历史和当期用途。可核的存档取得时间见 [归档时钟](assessment/historical-101e14f2eeeea0c458f8/first-receipt.json)，两版均在 2026 年。行情权限另看 [供应商条件](https://sharadar.com/terms)。用途按本项目已核范围执行。
- 01 原 rules.py 变化后旧风险证据失效。保留原文和原失败，改用同摘要的 01 归档核对。重验 71 项原输入和新增两项，四个风险窗口结果未变。整数限制变更后已按原文本、逐证券日期和受影响单元全量复核。01 已 [重新签收缺件与成交量对账](../Framework/01-b04-6230bee1d52232dc.json)。两线小数、科学记数法和零量分列，未转换成实际股数。
- 原申报与资产负债表的接收可独立继续。增加首版纯价格方法不等待全库、原六项或旧 527 方法。BusinessQuant 03 的 30 份校验和按终局复读，未接入任何未验字段。
- 剩余工作按用途估算。历史和当期各两线共四个独立的 B04 发布与 B05 收件单元。第一份合格原件到达后先验一条线，若窗口和规则均变更则复核全部四条。每条都需重验许可、身份、可用时钟、字段与原件、失败与恢复。共享边界变化则回归五个已有用途。未取得交付时限、可用范围和真实请求配额，无法给出有证据支持的日历工期。E02 还须验收和明确授权。
- 本轮只读继承原始目录。项目相对键 project/ 对应 restore/project，results/ 对应 restore/t7/计算结果。下表 SHA-256 为当次原文件字节，排除自引用的两份盘点输出和空工作锁。变化请保留旧件，按新版本另存并复核差异。

## 版本与接收事件

"""
    lines=[head,'| 用途 | SHA-256 | 发布时刻 UTC | 接收任务 |','|---|---|---|---|']
    for role,info in doc['releases'].items():
        lines.append('| [{}]({}) | {} | {} | {} |'.format(role,info['entry'],info['pin'],info['published_at'],info['receiver_task']))
    latest=doc['latest_receipt']
    lines.extend(['',f"五个入口共 {doc['release_inputs']} 个不同来源路径。计入附加原件、代码和复验清单共 {doc['source_count']} 个不同路径。最新缺件回读任务为 "+latest['task']+"。两次程序刷新与两次本机 HTTP 记录的风险和缺件摘要相同。", '',
        '## 逐件差异表', '', '| 文件 | SHA-256 | 状态 | 用途 | 限制与最近反例 |','|---|---|---|---|---|'])
    for path,v in doc['files'].items():
        lines.append('| [{}]({}) | {} | {} | {} | {} |'.format(path,path,v['sha256'],v['status'],v['group'],v['limitations']))
    lines.append('')
    return '\n'.join(lines).encode()
def save():
    state=audit()
    machine=DATA/'A02-文件盘点.json'
    table=DATA/'A02-文件盘点.md'
    with locked(MVP,True):
        for path,row in state['files'].items():require(digest(check_path(DATA/path,DATA))==row['sha256'],'changed before check')
        for path,body in ((machine,encode(state)),(table,write_table(state))):
            if not path.exists():put(path,body)
            require(path.read_bytes()==body,'do not overwrite changed inventory')
        print(len(state['files']),len(state['dependencies']),digest(machine),digest(table))
if __name__=='__main__':save()
