"""Rebuild affected date keys from provider ZIP members. Do not reassign any ticker."""
import csv,io,zipfile
from collections import Counter
from pathlib import Path
from center import M,V,read,guard,check,sha,external_output_lock
from governance import SNAP,WORK,PLAN,RULE
from evidence import acquisition,save_new
from normalize import connect
from security_timeline import FILES
from symbol_claims import OUT as FINDINGS,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'交易日期原始键独立回查'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='独立重建换码时点差异涉及的行情、每日基本面、公司行动和事件。识别时间区间错误与原始数值错误的区别。',
    范围='两宗发行人明确披露与供应商日期相差一天的事件，差异日期及其前后各一个交易日，原新代码同时查询。',
    输入='当前四张表的完整 ZIP、既有未发布证券区间和独立选取的申报事实。',
    判断规则='原件读至末尾，按 CSV 字段和原主键比对，不沿用分区序号过滤。以有效起日含、止日不含取出历史提示，另查首次可知时间。',
    输出='每项差异的原件行号、邻近报价所用代码、历史区间提示、已知信息缺口及检查回执。',
    独立验收='旧码与新码同时检索。相邻日作对照，方向相反的两个日期差分别核实。拒绝空键、重键、遗漏、多计和提前批准。',
    完成条件='四表键逐条一致，日期差异范围与两端相邻日区分，未确认的区间保留。')
WINDOWS={
    'TRLN':('LAB','2026-12-07','2026-12-08','2026-12-09','LAB'),
    'CRMTQ':('CRMT','2026-12-01','2026-12-02','2026-12-03','CRMTQ')}
def run():
    guard(OUT)
    acq=acquisition()
    receipt=FINDINGS/'逐项核对.json'
    anchor=read(receipt)
    check(sha(receipt)=='c43aebcb2968075516fecbce14ba6e9b19536b4f58ebefbbfd395fd89b3df9fc' and
          all(sha(FINDINGS/n)==h for n,h in anchor['refs'].items()),'绑定')
    periods=FILES/'periods.parquet'
    artifacts={}
    shots={}
    expected=read(FINDINGS/'日期影响.json')
    seen=Counter()
    neighbors=[]
    result={}
    with connect() as db:
        for t,(old,before,day,after,reported) in WINDOWS.items():
            rows=db.execute('select security_id,symbol_hint,exchange_hint,valid_from,valid_to,known_from,eligible from read_parquet(?) where ticker=? and valid_from<=? and valid_to>?',[str(periods),t,day,day]).fetchall()
            row,=rows
            check(row[1] in [old,t] and row[1]!=reported and not row[5] and row[6]=='NO','历史身份提示漂移')
            shots[t]=dict(day=day,issuer=reported,security=row[0],hint=row[1],venue=row[2],start=row[3],end=row[4],known=row[5],eligible=False)
    aliases={v:t for t,w in WINDOWS.items() for v in (w[0],t)}
    for tab in ('actions','events','stocks','daily'):
        ref=read(SNAP)[tab]
        p=Path(ref['path'])
        digest=sha(p)
        check(digest==acq['tables'][tab]['sha256'],'压缩包变化')
        keys=ref['pk']
        def key(obj):
            return tuple(obj[k] for k in keys)
        target=Counter(key(o['key']) for o in expected if o['part'].split('/')[0]==tab)
        actual=Counter()
        with zipfile.ZipFile(p) as z:
            name,=z.namelist()
            check(name==tab+'.csv','成员')
            with z.open(name) as member:
                records=csv.reader(io.TextIOWrapper(member,encoding='utf-8-sig',newline=''))
                head=next(records)
                a,b=head.index('ticker'),head.index('date')
                count=0
                for count,values in enumerate(records,1):
                    t=aliases.get(values[a])
                    if t is None:continue
                    old,before,day,after,reported=WINDOWS[t]
                    if values[b] not in (before,day,after):continue
                    check(len(head)==len(values),'字段')
                    obj=dict(zip(head,values))
                    pk={k:obj[k] for k in keys}
                    neighbors.append(dict(table=tab,number=count,key=pk,window=t,affected=values[b]==day))
                    if values[b]==day:actual[key(obj)]+=1
                    if tab=='stocks':seen[t,values[b],values[a]]+=1
            artifacts[tab]=dict(path=str(p),sha256=digest,rows=count,crc=z.getinfo(name).CRC)
        check(actual==target and set(actual.values())=={1},'差异原始键 '+tab)
        result[tab]=len(actual)
        print(tab,count,result[tab],flush=True)
    check(seen==Counter((t,d,t) for t,w in WINDOWS.items() for d in w[1:4]),'相邻日行情代码')
    check(sum(result.values())==len(expected)==11 and all(not x['eligible'] for x in expected),'待审范围')
    cfg=dict(plan=sha(PLAN),version=RULE,snapshot=V,script=sha(SCRIPT),policy=POLICY,findings=sha(receipt),
       inputs=artifacts,periods=sha(periods),intervals=shots,keys=neighbors,confirmed_keys=result,eligible=False)
    OUT.mkdir(parents=True,exist_ok=True)
    f=OUT/'原始键复核.json'
    print(f,save_new(f,cfg),result,len(neighbors))
if __name__=='__main__':
    with external_output_lock(M/'换码原始键.lock'):run()
