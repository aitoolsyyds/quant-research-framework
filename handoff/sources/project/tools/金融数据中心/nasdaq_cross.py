"""Two-sided reconciliation. Compare every exchange event and every relevant raw company action."""
import argparse
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,check,guard,read,sha,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import save_new
from nasdaq_status import OUT as STATUS,SCOPE
from nasdaq_status_check import OUT as INDEP
from symbol_effective_check import OUT as DATES
from security_timeline import FILES,OUT as HIST
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'交易所与历史区间双向'/sha(SCRIPT)[:16]
from nasdaq_status import POLICY as BASE
POLICY=dict(BASE,目标='对纳斯达克状态表每行查原始和更正后历史代码区间及对应动作，反查各市场的可比供应商行动。',
    范围='逐窗口纳入所有日期和事件。供应商取 listed、delisted、强制与自愿退市、转板两侧、曾用代码和新名。其他市场仍计入供应商分母。',
    业务边界='同一天同码仅作候选。发行人、股类、费用、许可、有效时间以及已知时间另审。退市、停牌、预计新增和实际新增不可替换。',
    输入='已复读的交易所逐页状态、完整行动、历史区间、独立核对的交易代码有效日更正。',
    判断规则='按市场有效日及原文符号对左闭右开历史区间。保留所有候选与原日期对照，区间外原码不外推。仅对已证明的代码日期重映射对应行动，其他日期不变。相同键多事件均保留。',
    核验依据='原始交易所记录、公司行动 ZIP、证券区间与更正依据。',
    容差='日期及代码逐字符相等，不作模糊窗口匹配。',
    输出='按页和行定位的正向证据、完整行动键的反向证据、同日新增和删除与更名中的未匹配、修正影响。',
    异常分类='多候选、无区间、无动作、非同类、场所不详、代码或日期争议。不能把无同日记录算作已证缺失。',
    修复方法='按原文、先前或后续代码、场所变化和时间回查。原键保留，跨证券不得合并。',
    修复边界='不把公告时间回填为历史可用时刻，不对其他市场判错，不改原始行动日期。',
    关联影响='Q02、Q03、Q04、Q09、Q14、Q19、Q21、Q22。',
    独立验收='SQL 区间连接与两个方向的原事件键集合重建，原始行动全量回查，检查同日不同事件、暂停、预告和修正两侧。',
    失败恢复='读取固定版本的窗口及全局更正清单，单独验证各窗口，故障仅重验对应窗口。',
    完成条件='两个方向完整覆盖范围、重建和日期变动核对通过，仅形成核验线索，授权及身份未核不得实际使用。')
TYPES={'listed':'Security Additions','delisted':'Issue Deletions','regulatorydelisting':'Issue Deletions',
       'voluntarydelisting':'Issue Deletions','exchangefrom':'Issue Deletions','exchangeto':'Security Additions',
       'namechangeto':'Name/Symbol Changes','tickerchangefrom':'Name/Symbol Changes'}
def prepare():
    ref=FILES/'区间.json'
    doc=read(ref)
    corrections=DATES/'边界复核.json'
    hashes=read(corrections)['refs']
    check(sha(corrections)=='629e4e7c6e98c3387af05d75de0aca1c85afe0c479e62392ed3582601f367ef0' and
          all(sha(DATES/k)==v for k,v in hashes.items()) and sha(HIST/'范围.json')==doc['binding'],'证据')
    check(all(sha(FILES/f)==doc['files'][f] for f in ['periods.parquet','edges.parquet']),'区间与事件')
    fixes=read(DATES/'更正.json')
    base=defaultdict(list);updated=defaultdict(list)
    diff={tuple(z[:4]):a for entry in fixes.values() for z,a in zip(entry['base'],entry['adjusted'])}
    switches={(e['security'],e['old'],e['base'][0][1]):e['revised'] for e in fixes.values()}
    with connect() as d:
        for s,t,lo,hi in d.execute('select security_id,symbol_hint,valid_from,valid_to from read_parquet(?)',[str(FILES/'periods.parquet')]).fetchall():
            record=(s,t,lo,hi)
            base[t].append((s,lo,hi))
            if record in diff:
                a,b,lo,hi=diff.pop(record)[:4]
                check(a==s and t==b,'身份改变')
            updated[t].append((s,lo,hi))
        check(not diff,'未找到区间')
        actions=d.execute("""select date,action,ticker,name,contraticker,contraname,security_id,phase from read_parquet(?)
                           where date>=? and date<=? order by 1,2,3,4,5,6""",[str(FILES/'edges.parquet'),SCOPE[-1][0],SCOPE[0][1]]).fetchall()
    choices=[]
    edits=set()
    for day,kind,code,name,other,othername,sid,phase in actions:
        if kind not in TYPES:continue
        key=[day,kind,code,name,other,othername]
        symbol=code
        effective=day
        if kind=='tickerchangefrom' and (sid,day,other) in switches:
            effective=switches[sid,day,other]
            edits.add(sid)
        choices.append(dict(pk=key,sid=sid,phase=phase,symbol=symbol,original=day,effective=effective,kind=TYPES[kind]))
    check(edits=={e['security'] for e in fixes.values()} and len(choices)==len({tuple(a['pk']) for a in choices}),'行动覆盖')
    return base,updated,choices,dict(script=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,
           periods=sha(ref),adjustments=sha(corrections),types=TYPES,all_window_actions=len(choices))
def candidates(periods,t,day):
    return sorted(s for s,lo,hi in periods.get(t,[]) if lo<=day<hi)
def run(n):
    guard(OUT)
    check(1<=n<=len(SCOPE),'窗口')
    pre,post,choices,cfg=prepare()
    OUT.mkdir(parents=True,exist_ok=True)
    binding=save_new(OUT/'规则.json',cfg)
    refs={}
    for lo,hi in SCOPE[:n]:
        source=STATUS/(lo+'.json')
        proof=INDEP/(lo+'.json')
        check(sha(source)==read(proof)['window'] and read(proof)['script']==sha(SCRIPT.with_name('nasdaq_status_check.py')),'窗口版本')
        inputs=read(source)
        events=inputs['records']
        current=[a for a in choices if lo<=a['original']<=hi]
        check(current==[a for a in choices if lo<=a['effective']<=hi],'修订跨窗，需整体重建')
        before=defaultdict(list);after=defaultdict(list);reverse=defaultdict(list)
        for i,a in enumerate(current):
            before[a['original'],a['symbol'],a['kind']].append(i)
            after[a['effective'],a['symbol'],a['kind']].append(i)
        links=[]
        for row in events:
            page,num,day,t,name,kind,*_=row
            ref=[page,num]
            key=(day,t,kind)
            reverse[key].append(ref)
            p=candidates(pre,t,day);q=candidates(post,t,day)
            valid=[j for j in after[key] if current[j]['sid'] in q]
            links.append(dict(row=ref,day=day,symbol=t,kind=kind,original_ids=p,interval_ids=q,
                original_edges=before[key],edges=after[key],consistent=valid,eligible=False))
        for a in current:
            a.update(original_events=reverse[a['original'],a['symbol'],a['kind']],events=reverse[a['effective'],a['symbol'],a['kind']],eligible=False)
        summary=dict(exchange=len(events),vendor=len(current),prior_intervals=sum(bool(a['original_ids']) for a in links),
             with_interval=sum(bool(a['interval_ids']) for a in links),multiple_ids=sum(len(a['interval_ids'])>1 for a in links),
             changed_interval=sum(a['interval_ids']!=a['original_ids'] for a in links),
             prior_actions=sum(bool(a['original_edges']) for a in links),with_action=sum(bool(a['edges']) for a in links),
             changed_action=sum(a['edges']!=a['original_edges'] for a in links),cross=sum(bool(a['consistent']) for a in links),
             reverse_hits=sum(bool(a['events']) for a in current),combined=sum(len(a['events']) for a in current),
             left=Counter(a['kind'] for a in links if not a['interval_ids']),right=Counter(a['pk'][1] for a in current if not a['events']))
        check(sum(len(a['edges']) for a in links)==summary['combined'] and
              all(not a['edges'] for a in links if a['kind'] in ('Issue Suspensions','Anticipated Security Additions')),'不可代用')
        out=OUT/lo
        out.mkdir(exist_ok=True)
        record=dict(source=sha(source),proof=sha(proof),rule=binding,forward=save_new(out/'状态.json',links),
            reverse=save_new(out/'行动.json',current),counts=summary,eligible=False)
        refs[lo]=save_new(out/'窗口.json',record)
        print(lo,refs[lo],{k:v for k,v in summary.items() if isinstance(v,int)},flush=True)
    if n==len(SCOPE):
        check(sum(read(OUT/k/'窗口.json')['counts']['vendor'] for k in refs)==len(choices),'全量')
        print(OUT,save_new(OUT/'全部窗口.json',dict(binding=binding,refs=refs,eligible=False)))
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--windows',type=int,default=len(SCOPE))
    with external_output_lock(M/'交易所历史对照.lock'):run(ap.parse_args().windows)
