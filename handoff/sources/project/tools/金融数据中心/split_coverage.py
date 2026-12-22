"""Account for every in/out-of-range split, look for ADR overlap and test a rejected shortcut."""
from collections import Counter
from decimal import Decimal, getcontext
from pathlib import Path
import csv

from center import V, M, guard, sha, read, check, external_output_lock
from evidence import acquisition, commit, save_new
from governance import RULE, PLAN, WORK, QUEUE
from normalize import connect
from quote_check import checked_manifest

PREV = WORK/'行情参照/拆股口径-fdb23453298ff4a9'
RULES = {
    '目标':'核清拆股无同日报价原因。比较两种调整处理的实际误报风险，不根据基准名改价。',
    '范围':'全部 split 和 adrratiosplit 记录。全期间股票及其他产品首末行情、同日观测和拆股前后相对价格。',
    '业务边界':'报价边界不等于上市退市边界。未来事件和首条报价前事件不混入已观察基准。ADR 关系不是可追加乘数。',
    '输入':'D002、D003、D004、D007，拆股基准回执及其逐事件证据',
    '输出':'各事件主档和实测日期、同日状态、ADR 重合、前一实际报价的处理前后敏感性和控制样本',
    '判断规则':'核对实际最早、最晚、事件当日是否存在；在两来源均有完整价格且变化类型可分时比较拆股前未经变换及单次归一后的差额。',
    '核验依据':'主档日期与实际行情分别重建；对照前一轮逐事件观测。SEC 样本和两种逻辑独立复核。',
    '容差':'保留旧 1% 严格大于口径作为敏感性筛查，按十进制和有理数计算。跨过阈值不证明正确。',
    '异常分类':'报价前、观察期后、区间内无报价、正常有报价、主体缺失分开。比较组外均单列，不剔除事件。',
    '修复方法':'先核当期证券和交易资格、申报状态、比例与最后基准日，再针对公开证据确认的区间单独复核',
    '修复边界':'不得依据价格接近度选择转换。不会修改价格、更正索引或候选资格。',
    '关联影响':'Q05、Q06、Q08、Q09，跨事件价格窗口及尚未发生的公告事件',
    '独立验收':'按主档与观察窗口两路查证，核对首末日、日期上下界、重复计入 ADR 与前后日切换反例',
    '失败恢复':'核对输入版本、文件、回执与键。若不一致则停止登记，保留原始索引',
    '完成条件':'全部事件按分类对账，计算同一分母下改善和恶化数。缺真实公告或历史主体则不计入正式使用。',
    '持续维护':'新价格、公告或证券变更后重查未来与首期缺口，保留旧回执与复现方法',
}


def experiment(data):
    from fractions import Fraction
    comparison = []
    aggregate = Counter()
    excluded = Counter()
    for product,items in data.items():
        for x in items:
            if x['primary_state']=='NO_EVENT_QUOTE':
                continue
            group=x['reference_state']
            if x['primary_state']!='SPLIT_STEP' or group not in ('SPLIT_STEP','NO_RELATIVE_STEP'):
                excluded[product,x['primary_state'],group]+=1
                continue
            fields=['prev_adjusted','prior_split','factor','event_adjusted','split_px']
            px,ref,ratio,cur,other=[Decimal(x[k]) for k in fields]
            base=abs(px-ref)*100>ref
            trial=abs(px*ratio-ref)*100>ref
            after=abs(cur-other)*100>other
            a,b,f,c,d=[Fraction(x[k]) for k in fields]
            check([base,trial,after]==[abs(u/v-1)>Fraction(1,100) for u,v in [(a,b),(a,b/f),(c,d)]],'rational verification')
            state=('BELOW_BOTH','ABOVE_AFTER_ONLY','ABOVE_BEFORE_ONLY','ABOVE_BOTH')[int(base)*2+int(trial)]
            aggregate[product,group,state,after]+=1
            comparison.append([product,x['ticker'],x['date'],x['prev_day'],group,state,after])
    return dict(groups=[[*k,n] for k,n in sorted(aggregate.items())],unassessed=[[*k,n] for k,n in sorted(excluded.items())],
                columns=['product','ticker','event','previous_observation','relative_basis','comparison','event_day_over_one_percent'],
                comparison=comparison,
                decision='不采用统一乘除调整。仅作单一事件敏感性试验，保留原值；其他事件及报价基准仍待独立核实。')


def run():
    getcontext().prec=80
    prior=PREV/'拆股基准核对.json'
    report=read(prior)
    check(sha(prior)=='035300fdac3383d35f43b92d4a0d1c2f178a69dd2d7ee8ab4af01690a21f59f7'
          and report['binding']==sha(PREV/'规则与范围.json'),'prior')
    events={}
    for product,item in report['tables'].items():
        path=PREV/(product+'.json')
        check(sha(path)==item['sha256'],'event evidence')
        events[product]=read(path)['rows']
    proof=acquisition()['tables']
    sources={t:checked_manifest(t,proof) for t in ('stocks','funds','actions','tickers')}
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'frozen tasks')
    with QUEUE.open(encoding='utf-8-sig') as f:
        tasks=[x for x in csv.DictReader(f) if x['parent']=='Q09' and x['dataset']=='actions']
    check({j['input']:j['expected_sha256'] for j in tasks}==sources['actions'],'action coverage')
    output=WORK/'行情参照'/('事件覆盖-'+sha(Path(__file__))[:16])
    guard(output,3<<30)
    output.mkdir(exist_ok=True)
    binding=save_new(output/'规则与范围.json',dict(plan=sha(PLAN),version=RULE,snapshot=V,rule=RULES,
              sources=sources,denominator=report['events']+read(PREV/'规则与范围.json')['adr_excluded'],
              program=sha(Path(__file__)),prior=sha(prior),tasks=tasks))
    with connect() as db:
        for t,files in sources.items():
            db.read_parquet(list(files),hive_partitioning=False).create_view(t)
        db.execute("""create temp table master as select ticker,"table" as product,permaticker,firstpricedate,lastpricedate
                 from tickers where "table" in ('stocks','funds')""")
        check(db.sql('select count(*)=count(distinct ticker) from master').fetchall()==[(True,)],'multiple products')
        db.execute("""create temp table listed_events as
               select ticker,date,action,value,contraticker from actions where action in ('split','adrratiosplit')""")
        db.execute("""create temp table prices as select 'stocks' product,ticker,min(date) earliest,max(date) latest
                      from stocks group by ticker union all select 'funds',ticker,min(date),max(date) from funds group by ticker""")
        db.execute("""create temp table quoted as
             select ticker,date,'stocks' product from stocks semi join listed_events using(ticker,date)
             union all select ticker,date,'funds' from funds semi join listed_events using(ticker,date)""")
        last = db.sql('select max(latest) from prices').fetchall()[0][0]
        cur=db.execute("""select e.*,m.product,m.permaticker,m.firstpricedate,m.lastpricedate,
                p.earliest,p.latest,q.date is not null as quote_found,
                count(*) over(partition by e.ticker,e.date) as joint_count,
                case when p.earliest is null then 'NO_SERIES' when e.date<p.earliest then 'BEFORE_QUOTES'
                  when e.date>p.latest then 'AFTER_QUOTES' when q.date is null then 'INTERNAL_GAP'
                  else 'QUOTED' end as status
                from listed_events e left join master m using(ticker)
                left join prices p on m.ticker=p.ticker and p.product=m.product
                left join quoted q on e.ticker=q.ticker and e.date=q.date and m.product=q.product order by e.action,e.ticker,e.date""")
        columns=[x[0] for x in cur.description]
        entries=[dict(zip(columns,row,strict=True)) for row in cur.fetchall()]
    index={(r['action'],r['ticker'],r['date']):r for r in entries}
    check(len(entries)==len(index)==report['events']+read(PREV/'规则与范围.json')['adr_excluded'],'event keys')
    check(all(e['firstpricedate']==e['earliest'] and e['lastpricedate']==e['latest'] for e in entries),'master dates')
    statuses=Counter((x['action'],x['status']) for x in entries)
    for product,items in events.items():
        for r in items:
            key=('split',r['ticker'],r['date'])
            x=index[key]
            check((x['product']==product and x['quote_found'])==(r['event_raw'] is not None),'quote link')
    test=experiment(events)
    checkout=output/'假设对照.json'
    exp_hash=save_new(checkout,test)
    check(len(test['comparison'])+sum(x[-1] for x in test['unassessed'])==report['same_day'],'comparison coverage')
    details=output/'逐事件范围.json'
    event_hash=save_new(details,entries)
    check(all(checked_manifest(t,proof)==files for t,files in sources.items()),'file drift')
    states={x['id']:'PARTIAL' for x in tasks}
    summary=output/'事件日期覆盖.json'
    save_new(summary,dict(plan=sha(PLAN),version=RULE,snapshot=V,states=states,binding=binding,
            last_quote=last,counts=[[*k,n] for k,n in sorted(statuses.items())],events=event_hash,experiment=exp_hash,
            combined_adr=sum(r['action']=='adrratiosplit' and r['joint_count']>1 for r in entries),
            after_snapshot=sum(r['date']>last for r in entries),tested=len(test['comparison']),published=False,
            limits='按有报价的证券范围界定。证券可能更名或合并，报价起点不等于上市日，交易资格与公告真实时点另核。'))
    commit({k:(s,summary) for k,s in states.items()})
    print(summary,sha(summary),statuses,test['groups'])


if __name__=='__main__':
    guard()
    with external_output_lock(M/'事件日期覆盖.lock'):
        run()
