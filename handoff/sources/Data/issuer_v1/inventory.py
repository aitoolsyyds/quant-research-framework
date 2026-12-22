"""A02 snapshot of 02 files and the task/permission handshake. v1 remains untouched."""
from issuer_v1.integrity import *
from collections import defaultdict
import json,sys,os
V1='41258ac078927b7470a52ed64cbaa72cc3b18af22315efb85eeecf5cf35efe21'
V1MD='c5b2218ecf4d56e70dd5f471edea50899f52be30f7b4223382ff8b28609f202d'
HAND='69ef066daa04efbaec156685c2155e1abf870b1fed7f9e568fc4281ed836b74b'
PROGRESS='982e1cd142596b2baf00cd53049f74c5e1783e9aa193dcd837cced4e2eacb007'
BEFORE='00b7543ae768ca1d08f27f54c70af7233cbe774bca442c0143dfe34e74344275'
START='a9ab0bd831f39899f490793b55d5e39376be3fea27958f7cfe09d140f8a51aab'
LAUNCH='results/Windows-MVP/Framework/Start-Research.cmd'
TESTS={'scope-tests.json':'f3b0b9471df185a394ebc8c857f53abdb6f96750840e1e30f83056b88b0ad186',
       'isolated-checks.json':'55ddb3fab3318875b3d4e96e7d92ba4471088a7b2ea17bfc6af99bfa14df9b61',
       'branch-checks.json':'714b83d9a5cd0a6c87a0d9aff11f61b4959cde194d63e99abec6480de09acfa3',
       'windows-tests.json':'6ef453286b762285041de06cdcb80d2347d339073d4da6816f2278f475d8c4a7'}
BOUND={'01-anomaly-handoff-v1.md':'c8f0b0ca567cc93c8bdcf0f30acf090aec45d7f649ec9e1c519efdc8cfd66b17',
       '01-issuer-handoff-v1.md':'0fc559fadb66b8a8be40144bf3ea4bd16c6d388906bb018b2ac695ce623aaa73',
       '01-issuer-pair-handoff-v1.md':'afcbb4fceb4b57ae7721869ea44d0bc0f766f637ca4c4d49cb774c27a21caf34',
       'Check-Pair.cmd':'ccfe1432a4191d0d06b2bdc0bf03b4407d339d09eb2f2cb7755672ce3239b97c',
       'Check-Anomalies.cmd':'f8dcf991892af8685cede3a53476a0705c30738df145d0d6ed0be16a26a9e932',
       'A02-文件盘点-v15.md':'a7eab2b32978c59c61ae997e001c1830a0270dcd60511e93bdf3e88d771e97af',
       'check_handback.py':'ccd3ea8cb36b02c3018c693226d4829af3b102b6c6f3efc489a4fc83a8ae6b86'}
SNAPSHOT=DATA/'A02-文件盘点-v2.json'
REPORT=SNAPSHOT.with_suffix('.md')
def keypath(key):
    b,rel=key.split('/',1)
    require(b in ('project','results'),'unknown dependency root')
    root=PROJECT if b=='project' else ROOT
    return check_path(root/rel,root)
def family(name):
    p=Path(name)
    if name in ('A02-文件盘点.json','A02-文件盘点.md','goal-progress-v3.json','02-最新进度.md','issuer_v1/inventory.py'):
        return 'A02 与原生 Goal','已记录','保留原版和摘要变化，未授予新用途。'
    if name.startswith('readback-') or 'receiver_archive' in name or p.name in ('counter_pair.py','counter_anomaly.py','receipt.py'):
        return '01 同批接收','仅隔离已验','核对原件、任务和归属。B05 信号待验。'
    if p.name in ('scope-tests.json','scope_control.py'):
        return 'B01 旧观察范围','仅隔离已验','完整性仅限两个历史诊断分母，不能据此推定交易所资格。'
    if p.name in ('Verify-MVP.cmd','branch-checks.json','branch_check.py','checks.py','integrity.py','isolated-checks.json','health.py','windows-tests.json'):
        return '复核及缺件恢复','仅隔离已验','离线核对，无供应商下载、调度或信号。'
    if p.parts[0]=='anomaly_v1' or p.name in ('anomaly-handoff-v1.md','anomaly_days.py','flag_covers.py','flag-corroboration.json','supplemental-fields.json','print_days.py','amended.py') or 'off_exchange' in p.parts:
        return 'B01 B02 股数异常','仅隔离已验','场外记录和申报按原范围核对。身份、全市场成交、停牌未核。'
    if p.parts[0]=='issuer_pair_v1' or p.name in ('issuer-pair-handoff-v1.md','pair.py','basis.py','public-example.json'):
        return 'B02 本人股数对账','仅隔离已验','订阅有效期本人本机，调整后股数不能当作实际原股数。'
    require(p.parts[0]=='issuer_v1' or name=='issuer-handoff-v1.md','unclassified '+name)
    return 'B01 B02 B03 普通股封面和权益','仅隔离已验','公开索引与公告。受理不证明首收，支付计划不证明到账。'
def fileset():
    out={}
    for p in DATA.rglob('*'):
        require(not p.is_symlink(),'link')
        if p in (SNAPSHOT,REPORT,DATA/'.work.lock') or p.is_dir():continue
        check_path(p,DATA)
        st=p.stat()
        require(p.is_file() and st.st_nlink==1 and not p.name.endswith('.part'),'unexpected entry')
        out[str(p.relative_to(DATA))]=(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)
    return out
def stocktake(src,snapshot,previous):
    info={}
    for n in sorted(snapshot):
        p=DATA/n
        if n in previous:
            v=previous[n]
            require(snapshot[n][2]==v['bytes'],'version 1 size')
            h=v['sha256']
            info[n]=v
        else:
            g,s,l=family(n)
            h=digest(p)
            info[n]=dict(group=g,status=s,limitations=l,bytes=snapshot[n][2],sha256=h)
        src.pin(p,h)
    require(set(previous)<=set(info),'v1 missing')
    return info
def verify_pair(src,old,add):
    q=src.read(F/'01-handback-69ef066daa04efba.json',HAND)
    prog=src.read(DATA/'goal-progress-v3.json',PROGRESS)
    joint=src.read(DATA/'joint-01.json',prog['receiver']['prior_joint_sha256'])
    require(q['evidence']==PROGRESS and q['program']==BOUND['check_handback.py'] and q['metadata_only'] is True,'receipt lineage')
    require(q['B04']==prog['B04'] and q['B05']==prog['B05_signals_accepted']==0 and q['B04']['no_candidate_count'] is None and
            q['B04']['cancel_on_withdrawal'] is True and all(q['B04'][s]==dict(long=False,short=False) for s in ('historical','current')),'signal')
    prev={**joint['prior'],**joint['receipts']}
    extra={n['purpose']:n for n in prog['receiver']['new']}
    require(set(prev)==set(old['releases']) and set(extra)==set(EXT) and len(q['entries'])==8 and set(q['entries'])==set(prev)|set(extra),'all purposes')
    results={}
    for name,e in q['entries'].items():
        home=DATA if name=='historical' else DATA/name
        path=home/'current.json'
        ptr=src.read(path,digest(path))
        require(ptr['manifest']=='releases/'+e['batch']+'/manifest.json' and ptr['batch_id']==e['batch'] and ptr['sha256']==e['manifest'],'entry')
        mp=home/ptr['manifest']
        m=src.read(mp,e['manifest'])
        require(m['batch_id']==e['batch'] and m['status']==ptr['status']=='diagnostic_only' and
                m['allowed_uses']==e['scope'] and m['permissions']==e['permissions'] and m['permissions'] and all(v is False for v in m['permissions'].values()) and
                m['signal_available_at'] is None and m['withdrawn_at'] is None and m['real_data'] is True,'status/permission drift')
        for fn,sha0 in m['files'].items():src.pin(mp.parent/fn,sha0)
        add(m['sources'],name)
        if name in prev:
            v=prev[name]
            z=old['releases'][name]
            require(e['batch']==v['batch_id']==z['batch'] and e['manifest']==v['sha256']==z['pin'] and
                    e['task']==v['task']==z['receiver_task'] and z['entry_sha256']==digest(path),'old receipt')
            results[name]=z
        else:
            require(checked(name,EXT[name],False)==m,'release')
            restrictions(m)
            u=extra[name]
            r=src.read(DATA/u['receipt'],u['sha256'])
            add(r['inputs'],u['receipt'])
            prefix={PUBLIC:'issuer',MATCH:'issuer-pair',KIND:'anomaly'}[name]
            ind=src.read(F/('01-'+prefix+'-receipt-'+e['receiver'][:16]+'.json'),e['receiver'])
            events=r.get('manual_refreshes',r.get('checks'))
            require(e['receiver']==r['receiver'] and r['task']==ind['task']==e['task'] and r['batch']==e['batch'] and
                    e['manifest']==r['manifest']==u['manifest']==EXT[name] and u['signal'] is r['signal_received'] is r['eligible_for_B05'] is False
                    and len(set(events))==u['manual_verified']==2,'new purpose')
            results[name]=dict(entry=str(path.relative_to(DATA)),entry_sha256=digest(path),batch=e['batch'],pin=e['manifest'],manifest=ptr['manifest'],
                    purpose=e['scope'],receiver_task=e['task'],receiver_sha256=e['receiver'],readbacks=events,published_at=m['published_at'],
                    sources=len(m['sources']),class_check=m['quality'],signal_available_at=None,post_status='diagnostic_only')
    return q,results
def build():
    personal_checks()
    src=Sources()
    old=src.read(DATA/'A02-文件盘点.json',V1)
    src.pin(DATA/'A02-文件盘点.md',V1MD)
    src.pin(DATA/'02-最新进度.md','b9367c61a84cc378359ae05173d17a520282705cf975e8fb8ae0e45a5848c333')
    permit(src.read(DATA/'personal-scope.json',PLAN),src.read(DATA/'entitlement-personal.json',RIGHTS))
    require(len(old['files'])==112 and len(old['dependencies'])==337 and old['dependencies'][LAUNCH]['sha256']==BEFORE and
            old['dependencies'][LAUNCH]['used_by']==['A02'],'legacy inputs')
    deps={}
    def add(pins,role):
        for k,h in pins.items():
            require(k!=LAUNCH or role=='A02','launcher use')
            if k in deps:
                require(deps[k]['sha256']==h,'mixed versions '+k)
                deps[k]['used_by']=sorted(set(deps[k]['used_by'])|{role})
                continue
            if k.startswith('results/Windows-MVP/Framework/'):group='01 同批次回执或程序'
            elif k.startswith('results/Windows-MVP/Data/'):group='02 固定版本'
            elif k.startswith('project/'):group='项目原件'
            elif '/FINRA/' in k:group='场外日文件'
            else:group='数据和来源存档'
            deps[k]=dict(sha256=h,source=group,scope='只限对应的本机核对',used_by=[role])
    for k,v in old['dependencies'].items():
        if k==LAUNCH:continue
        deps[k]=dict(v)
    add({LAUNCH:START},'A02')
    add({'results/Windows-MVP/Framework/'+k:v for k,v in BOUND.items()},'01 手动入口及只读证据')
    add({'results/Windows-MVP/Framework/01-handback-69ef066daa04efba.json':HAND,
         'results/Windows-MVP/Data/goal-progress-v3.json':PROGRESS},'双方同批元数据回读')
    for fn,h in TESTS.items():
        proof=src.read(BASE/fn,h)
        if fn=='windows-tests.json':
            require(proof['full']['exit']==proof['public_only']['exit']==0 and proof['signal'] is False,'Windows entry')
            add({'results/Windows-MVP/Data/Verify-MVP.cmd':proof['entry'],'results/Windows-MVP/Data/issuer_v1/health.py':proof['health']},fn)
        else:add(proof['inputs'],fn)
    with locked(MVP,False):
        before=fileset()
        paired,releases=verify_pair(src,old,add)
    actual=stocktake(src,before,old['files'])
    for k,v in deps.items():src.pin(keypath(k),v['sha256'])
    require(b'--check-recovery' in keypath(LAUNCH).read_bytes(),'recovery switch')
    require(all(old['dependencies'][k]['sha256']==v['sha256'] for k,v in deps.items() if k in old['dependencies'] and k!=LAUNCH),'drift')
    report=dict(schema='02-inventory/2',version='20261222.2',previous=V1,previous_markdown=V1MD,requirements=old['requirements'],
        checklist=old['checklist'],files=actual,file_count=len(actual),source_count=len(deps),dependencies=deps,releases=releases,
        entry_changes=[dict(path=LAUNCH,before=BEFORE,after=START,affected=['A02'],prior_bytes_at_live_path=False)],
        unchanged_previous_files=len(old['files']),unchanged_previous_dependencies=len(old['dependencies'])-1,
        receipt=HAND,receipt_metadata_only=paired['metadata_only'],paired_as_of=paired['asof'],scope_02=old['scope_02'],scope_01=old['scope_01'],
        signal=False,automatic=False,B04=paired['B04'],B05=paired['B05'],qualification='individual diagnostic only',
        exclusions=['.work.lock',SNAPSHOT.name,REPORT.name])
    return report,before,src
def render(r,pin):
    lines=['# 02 数据文件差异和接收核对','',
        '2026-12-22 v2 · [使用入口](02-最新进度.md) · [逐项摘要和依赖](A02-文件盘点-v2.json) · [旧版](A02-文件盘点.md) · [01 对照版本](../Framework/A02-文件盘点-v15.md)','',
        f"盘点 {r['file_count']} 个文件、{r['source_count']} 个唯一依赖路径，两组存在交集。只排除锁和本版自身两个文件。机器清单 SHA-256 为 `{pin}`。源路径以 results/ 对应恢复区计算结果、project/ 对应项目代码。表中省略的旧文件仍在机器清单逐项列出。",'',
        '## 接收结论','',
        '逐一核对 [01 汇总回执](../Framework/01-handback-69ef066daa04efba.json) 的八个入口和 02 现存指针、清单、原件绑定、任务、权限及撤回状态。汇总只传元数据。额外核对三个新用途的 01 独立原回执及两次手动检查，见 [进度和入口](02-最新进度.md)。均未签发信号。历史和当前各 0/2，B05 真实信号接收为零。候选数量未知。','',
        '| 用途 | 02 清单摘要前 16 位 | 01 任务前 16 位 | 允许核对 |','|---|---|---|---|']
    for n,x in sorted(r['releases'].items()):
        lines.append(f"| [{n}]({x['entry']}) | {x['pin'][:16]} | {x['receiver_task'][:16]} | {', '.join(x['purpose'])} |")
    lines.extend(['','## 版本与影响','',
        '旧盘点的 112 个 Data 文件均未变。337 个依赖路径有 336 个仍匹配原摘要。唯一变化是 01 的 [启动脚本](../Framework/Start-Research.cmd)，目前含 --check-recovery。原摘要见下表，现路径没有旧字节。旧盘点中仅 A02 引用此脚本，八项数据源与回执没有新增该依赖。旧摘要不当作现版复验通过。','',
        '| 文件 | 旧 SHA-256 | 现 SHA-256 |','|---|---|---|',f'| Start-Research.cmd | {BEFORE} | {START} |','',
        '- SEC 归档日与索引日冲突保留。苹果页面相同事件的重复展示已按事件区分，股息除息日未推断。调整后与未调整价格差异未订正。未把 FINRA 局部证据解释成全市场成交。',
        '- 01 早期股数接收回执 6e42 的程序与后续文件不同，保留追溯。现用 c01b 版本，核原件、时区和两次实际回读。核查程序不再把本机自然日改变当作自动到期。',
        '- 原始查询一度触及隔离内存限额，改用指定两日和必要字段，不落临时数据。范围复查首轮缺少诊断表路径，明确绑定后独立运行。长短线各 11 种错误被识别，两种正常顺序均可读。',
        '- 手动核对和隔离恢复不触发新下载。完整资格、原始收件与时点、同版行情和公司行动、用途许可仍待证。外部资料到达时间未知，无法据文件数推定交付日期。','',
        '## 本版增加的文件','',
        '| 路径 | SHA-256 | 用途 | 现状 | 边界 |','|---|---|---|---|---|'])
    prior=json.loads((DATA/'A02-文件盘点.json').read_bytes())['files']
    for n,x in sorted(r['files'].items()):
        if n in prior:continue
        lines.append(f"| [{n}]({n}) | {x['sha256']} | {x['group']} | {x['status']} | {x['limitations']} |")
    return ('\n'.join(lines)+'\n').encode('utf-8')
def run():
    require(sys.argv[1:] in ([],['--save']),'option')
    with locked(DATA,True):
        r,before,src=build()
        b=encode(r)
        md=render(r,sha(b))
        verify_sources(src.pins)
        with locked(MVP,True):
            personal_checks()
            require(before==fileset(),'Data changed during read')
            for k,v in r['releases'].items():
                require(digest(DATA/v['entry'])==v['entry_sha256'],'current pointer moved')
            for f,body in [(SNAPSHOT,b),(REPORT,md)]:
                if sys.argv[1:]==['--save'] and not f.exists():put(f,body)
                if f.exists():require(check_path(f,DATA).read_bytes()==body,'immutable inventory')
                print(f.name,sha(body),len(body),f.exists())
        print('files',r['file_count'],'dep',r['source_count'],'receipts',len(r['releases']),'B05',r['B05'])
if __name__=='__main__':run()
