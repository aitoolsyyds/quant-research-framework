"""Separate new listings, code reuse and unsupported products before measuring source gaps."""
import csv
from collections import defaultdict,Counter
from decimal import Decimal
from pathlib import Path
from center import M,V,sha,check,guard,read,external_output_lock
from governance import PLAN,RULE,WORK
from normalize import connect
from evidence import save_new
from transfer_opening_check import load,OUT as QA
from transfer_opening import OUT as SRC
from security_timeline import FILES
from opening_archives import OUT as ARCH
from event_history_check import load_index
from kibot_reference import inventory,LEDGER,BRANCH,flags
from transfer_evidence import POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'交易所新增未见行情'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='追溯交易所实际新增记录中同名及区间候选均无报价的全部原始证券，包含非普通股及已退市证券。',
    范围='逐条核全窗口实际新增记录。无同日报价的未匹配部分全部分类，逐码检查股票、其他产品、日表新旧首日。可定位的早期日期全部保留。',
    业务边界='新增日不必是首笔成交日。原文名称只供查找。代码冲突、发行主体、转板、首次成交和授权范围分别查证。三种行情口径仍属一家来源。',
    输入='交易所实际新增，三表原始首行与独立回放，主档角色，转场事件，日期位图和 Kibot 原始、拆股及全复权请求原文件。',
    判断规则='用交易所当日所列代码精确查找。转入日和实际新增日分别保留。新证券与历史同名证券隔离。无匹配主档时保留交易所原键，不生成永久编号。有效日线要求成交量正、 OHLC 有效。',
    输出='原表行、主档证据、按日实际与预期、版本对比、外部价格原件行号、未覆盖及同码隔离。按每条事件计数，信号研究另审。',
    修复边界='不将新发行证券挂到同名退市证券，不用首笔报价推定上市资格或挂牌时点。不删除没有主档的品种。',
    独立验收='重读原始证券主档、交易所日表、Kibot 三种原始文件和列式历史分区。先验证分母再按报送批次分别复核。')
def external(wanted):
    files={}
    for mode,table in inventory().items():
        found={}
        for t,dates in wanted.items():
            if t not in table:continue
            f=BRANCH/'raw/kibot'/mode/(t+'.csv')
            check(sha(f)==table[t]['sha256'],'外部行情原件')
            hits={}
            with f.open(encoding='utf-8-sig',newline='') as src:
                for n,r in enumerate(csv.reader(src,strict=True),1):
                    day=r[0][-4:]+'-'+r[0][:2]+'-'+r[0][3:5]
                    if day in dates:
                        check(day not in hits and len(r)==6,'重复或字段')
                        hits[day]=[n,r[1:],flags(*map(Decimal,r[1:]))]
            found[t]=dict(path=str(f),digest=table[t]['sha256'],origin=table[t]['first_date'],values=hits)
        files[mode]=found
    return files
def run():
    guard(OUT,4<<30)
    versions=load()
    masks,days,proof=load_index()
    idx={d:i for i,d in enumerate(days)}
    conf=read(ARCH/'范围.json')['inputs']
    master=FILES/'roles.parquet'
    check(sha(master)==read(FILES/'区间.json')['files'][master.name],'证券主档')
    with connect() as db:
        rows=db.execute("""select "table",ticker,security_id,name,exchange,category,firstpricedate,lastpricedate,cik,cusips
                from read_parquet(?) where "table" in ('stocks','funds') order by 1,2""",[str(master)]).fetchall()
    roles={(role,t):list(r) for role,t,*r in rows}
    check(len(roles)==len(rows),'身份冲突')
    adds=read(SRC/'实际新增.json')
    leads={(z['ticker'],z['date']) for z in read(SRC/'转板领先.json')}
    wanted=defaultdict(set)
    result=[]
    for row in adds:
        if row['status']!='NO_OBSERVATION':continue
        t=row['ticker'];d=row['date']
        scope={k:{label:versions[ref['digest']].get(t,[])[:4] for label,ref in refs.items()} for k,refs in conf.items()}
        prices=[k for k in ('stocks','funds') if scope[k]['snapshot']]
        check(len(prices)<=1 and all(not (int(masks[k].get(t,'0'),16)>>idx[d])&1 for k in ('stocks','funds')),'价格键')
        role=prices[0] if prices else None
        identity=roles.get((role,t))
        span=[d]
        if role:
            start,end=scope[role]['snapshot'][1:3]
            check(identity is not None,'行情无主档')
            if end<d:status='RETIRED_KEY'
            elif d<start:
                status='BEFORE_FIRST'
                span=days[idx[d]:idx[start]]
                wanted[t].add(start)
            else:status='INSIDE_GAP'
        else:status='UNLISTED_KEY'
        wanted[t].update(span)
        result.append(dict(event=row,series=scope,table=role,role=identity,boundary=status,dates=span,transfer=(t,d) in leads,
            candidate=identity[0] if status=='BEFORE_FIRST' else None,
            master_boundary_conflict=bool(identity and identity[4:6]!=scope[role]['snapshot'][1:3]),eligible=False))
    data=external(wanted)
    tally=Counter();targets=[];all_sessions=[];scope=set()
    for r in result:
        z=r['event'];t=z['ticker'];d=z['date']
        state=r['boundary'];x=data['raw'].get(t)
        candidates=[]
        for day in r['dates']:
            raw=x['values'].get(day) if x else None
            if not raw or raw[2]&23:continue
            candidates.append(day)
            if state!='BEFORE_FIRST':continue
            key=(r['candidate'],day)
            scope.add(key)
            all_sessions.append([*key,t,d,z['source'],r['table'],raw[0],r['transfer']])
        r['unadjusted_positive_days']=candidates
        category='NO_FILE' if not x else 'DAY_POSITIVE' if d in candidates else 'DAY_NOT_POSITIVE_OR_ABSENT'
        r['comparison']=category
        tally[(r['table'] or 'UNKNOWN',state,category)]+=1
        if d in candidates and state=='BEFORE_FIRST':targets.append([t,d,r['candidate'],r['transfer']])
    check(len(result)==read(QA/'独立核验.json')['adds']['NO_OBSERVATION'],'缺口分母')
    check(any(z['event']['ticker']=='DIRT' and z['boundary']=='RETIRED_KEY' and z['candidate'] is None for z in result),'同名退市隔离')
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,origin=sha(QA/'独立核验.json'),scope=sha(SRC/'转板核验.json'),
        ledger=sha(LEDGER),master=sha(master),versions=sha(ARCH/'范围.json'),calendar=proof)
    binding=save_new(OUT/'范围.json',cfg)
    files={n:save_new(OUT/n,v) for n,v in [('交易所差异.json',result),('外部行情.json',data),('可查代码日.json',all_sessions)]}
    summary=dict(total=len(result),grouped=[[*k,v] for k,v in sorted(tally.items())],current_days=len(scope),position_refs=len(all_sessions),
        master_conflicts=[z['event']['source'] for z in result if z['master_boundary_conflict']],keys=targets,days=sum(len(z['dates']) for z in result if z['boundary']=='BEFORE_FIRST'))
    path=OUT/'全量核对.json'
    print(path,save_new(path,dict(binding=binding,files=files,stats=summary,eligible=False)),summary['grouped'],len(targets),len(scope))
if __name__=='__main__':
    with external_output_lock(M/'新增首日核对.lock'):run()
