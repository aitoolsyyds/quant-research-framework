"""Read every monthly ordinal list in Python and reproduce the full archived usage matrix without computing signals."""
from pathlib import Path
from collections import Counter,defaultdict
from center import M,V,guard,check,read,sha,external_output_lock
from governance import RULE,PLAN,WORK
from evidence import save_new
from normalize import connect
from filing_actual_inputs import RESULT,DATA,inputs,POLICY as BASE,MAP,RAW,SCOPE,CASES,gp
from filing_contexts import PROOF as FACTS,REPORT as CONTEXT
SCRIPT=Path(__file__)
OUT=WORK/'旧试算字段清单逐月复查'/sha(SCRIPT)[:16]
PROOF=OUT/'复核.json'
POLICY=dict(BASE,独立验收='从既有逐月列表重建每次观察的选中分支，以序号末项独立定位资产和时间，逐项比较全部输入角色。关注资产键逐项回到原始财报位置及原报对照。')
def run():
    guard(OUT,4<<30)
    old,months,cfg,b,n=inputs()
    q=read(RESULT)
    check(sha(RESULT)=='c824f308d5df983b73e11f176cdfa829c217b83a2f5f9f4eaf23e83de5e4a163'
       and sha(DATA)==q['data'] and months==q['months'] and q['mapping']==sha(MAP) and q['plan']==sha(PLAN),'来源')
    check(sha(FACTS)=='f6bd2c6d0d490ce33a10fd90004c66a1efd9d542e764eed6f297f50c4b0ee271' and read(FACTS)['source']==sha(CONTEXT),'原件对照')
    observed=read(FACTS)['results'];tested=read(CONTEXT)['results']
    issues=defaultdict(dict);fields=read(SCOPE)['fields'];special=set(map(tuple,cfg['priority']))
    for i,x in enumerate(fields):
        k=(x['ticker'],x['dimension'],x['date'],x['reportperiod'])
        check(x['field'] not in issues[k],'重复字段')
        issues[k][x['field']]=str(i)
    targets={tuple(v):str(i) for i,v in enumerate(cfg['targets'])}
    check(targets.keys()==issues.keys(),'键')
    evidence=read(MAP)['diff'];anchors=defaultdict(list);stats=Counter();refs=Counter();seen=set()
    with connect() as db:
        cur=db.execute('select ordinal,security_id,ticker,dimension,date,reportperiod,gp,assets,revenue,cor,modeled_utc from read_parquet(?)',[old['fact']['path']])
        by_id={}
        while chunk:=cur.fetchmany(8192):
            for oid,sid,tick,dim,day,end,gpval,assets,rev,cor,utc in chunk:
                by_id[oid]=(sid,(tick,dim,day,end),gpval,assets,rev,cor,utc)
        check(len(by_id)==327788,'事实表')
        db.read_parquet(str(DATA),hive_partitioning=False).create_view('links')
        db.execute("create temp table test as select *,substr(observation_date,1,7) ym from links")
        counts={}
        for month in sorted(months):
            actual={}
            for row in db.execute("select * exclude (ym) from test where ym=?",[month]).fetchall():
                check(row[:3] not in actual,'重复引用')
                actual[row[:3]]=row[3:]
            raw=db.execute("select security_id,observation_date,route,annual_ordinals,quarter_ordinals,reportperiod,exact,cutoff_utc,release_state from read_parquet(?)",
               [str(gp/(month+'.parquet'))]).fetchall()
            nv=0;total=len(actual)
            for sid,day,dim,annual,quarter,period,value,cut,release in raw:
                check((sid,day) not in seen and day.startswith(month),'月份')
                seen.add((sid,day))
                has=value is not None
                if has:
                    nv+=1
                    check(dim in ('ARQ','ARY') and len(quarter if dim=='ARQ' else annual)==(4 if dim=='ARQ' else 1)
                       and release=='HELD_CLOCK','试算边界')
                for group,ords in [('ARY',annual),('ARQ',quarter)]:
                    for j,idx in enumerate(ords):
                        name,k,g,assets,revenue,cost,known=by_id[idx]
                        check(name==sid and group==k[1] and known and known<=cut,'绑定输入')
                        used=has and dim==group
                        anchor=used and j==len(ords)-1
                        if used:
                            check(anchor==(period==k[-1]) and (not anchor or assets!=''),'期末')
                            check((group=='ARY' and g!='') or (revenue!='' and cost!=''),'原始流量')
                        kind='NO_VALUE' if not has else 'OTHER_BRANCH' if not used else 'SAME_PERIOD' if anchor else 'WINDOW'
                        num=used and group=='ARY' and g!=''
                        flow=used and not num
                        i=str(idx);target=targets.get(k)
                        hint=evidence.get(i,{})
                        expect=(group,dim,b['raw_positions'][i],n['raw_positions'].get(i),hint.get('state'),hint.get('candidate'),
                             hint.get('ordinal'),target,k in special if target else None,'assets' in issues[k] if target else None,kind,anchor,num,flow)
                        check(actual.pop((sid,day,idx))==expect,'字段使用 '+day+' '+i)
                        stats[kind]+=1
                        refs['asset']+=anchor;refs['annual']+=num;refs['flows']+=flow
                        if anchor and target and 'assets' in issues[k]:
                            j=issues[k]['assets']
                            check(assets==fields[int(j)]['original']==n['located'][target]['fields']['assets'],'原资产')
                            anchors[j].append(day)
            check(not actual,'多余引用')
            counts[month]=[len(raw),nv,total]
    records={}
    for i,dates in anchors.items():
        x=fields[int(i)]
        records[i]=dict(ticker=x['ticker'],cik=x['cik'],day=x['reportperiod'],form=x['original_form'],acc=x['possible_id'],
           amount=x['original'],currency=x['currency'],observations=dates,xml=tested[i]['state'],status=observed[i])
    check(len(seen)==346942 and sum(stats.values())==1653630 and dict(refs)=={'asset':210700,'annual':60612,'flows':600352}
       and sum(len(v) for v in anchors.values())==68 and len(records)==33,'总数')
    coverage=Counter()
    for v in records.values():coverage[v['xml']]+=len(v['observations'])
    out=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,source=sha(RESULT),xml=sha(FACTS),
      months=counts,status=dict(stats),roles=dict(refs),fields=records,summary=dict(coverage),eligible=False,corrected=0)
    OUT.mkdir(parents=True,exist_ok=True)
    print(save_new(PROOF,out),stats,refs,coverage,flush=True)
    check(read(PROOF)==out,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
