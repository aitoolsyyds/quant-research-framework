"""Replay actual model arrays against original D002 and D005 ZIP members without the normalizer."""
import io,zipfile,csv
from decimal import Decimal
from research_window_bridge import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
 connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as ORIGINAL,DEST as W,TABLES,inputs)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'原始压缩包复验'
REPORT=DEST/'原件逐键复验.json'
POLICY=dict(BASE,目标='不用标准化结果做预期值，从原始ZIP逐项核验四季度、年度、滚动与重述版本。',
 判断规则='从原始试算的必需分支重建每个观察的原行清单，按官方主档的永久号定位原件，不用当前代码拼接。原金额按十进制累加，任一季度空缺即无完整合计。以使用的最后一期申报日对齐ART。',
 输出='原始ZIP中数据行位置，原行数及字段、来源与复核范围。数据行从1开始，不含表头，多行文本按CSV记录计数。',
 独立验收='用独立CSV读取器与Python字典，不用标准化分区或已有汇总构造预期值。原始季度和年度逐行比较，按观察数组顺序核对末期及滚动。版本冲突和空值保留。',
 完成条件='全部原始ZIP CRC、原件数量、所有必要键、分支、季度、币种标记、重述及滚动对账。禁止把数值一致解释为正确。')
FREEZE=M/'冻结任务.json'
ARCHIVES={'tickers':('041050beff06e6d7d6f9308b9bebccfe3f12eb2f2bf51223b5747fb2694898f0',74882),
 'fundamentals':('62d1836aa8088f9d0acd9b843b73b86701e99a83105a011d363c155d5cd1f11c',3245355)}
def source(pins,kind):
    task=read(FREEZE)[kind]
    p=Path(task['path']);h,n=ARCHIVES[kind]
    check(sha(p)==h,'原始数据');pins[str(p)]=h
    csv.field_size_limit(16000000)
    with zipfile.ZipFile(p) as z:
        with z.open(kind+'.csv') as f:
            it=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
            header=next(it);check(header==task['fields'],'表头')
            cols=['table','ticker','permaticker','currency'] if kind=='tickers' else ['ticker','dimension','date','reportperiod','gp','assets','revenue','cor','fiscalperiod','fxusd','lastupdated']
            from operator import itemgetter
            projection=itemgetter(*(header.index(k) for k in cols))
            for i,line in enumerate(it,1):
                check(len(line)==len(header),'宽度')
                yield i,projection(line)
            check(i==n,'行数')
def recheck(db,pins,tmp):
    paths,reference,refs=inputs();pins.update(refs)
    db.read_parquet(paths,hive_partitioning=False).create_view('trial')
    db.read_parquet(reference,hive_partitioning=False).create_view('prior')
    q=db.execute
    need=set();anchors=set();count=0
    sql="""select security_id,observation_date,route,required,annual_ordinals,quarter_ordinals
       from trial where numerical_state='FINITE'"""
    for sid,d,route,req,annual,quarter in q(sql).fetchall():
        count+=1
        for k in req:
            ids=annual if k=='ARY' else quarter
            check(len(ids)==(1 if k=='ARY' else 4),'必需分支')
            need.update(ids)
            if k=='ARQ':anchors.add(ids[-1])
    check(count==210700 and len(need)==145113,'观察范围')
    roster={};by_symbol={}
    for i,(kind,symbol,perm,currency) in source(pins,'tickers'):
        if kind!='fundamentals':continue
        sid='SHARADAR:'+perm
        check(sid not in roster and symbol not in by_symbol,'歧义主档')
        roster[sid]=(i,symbol,currency);by_symbol[symbol]=sid
    check(len(roster)==17932,'主档')
    expected={};restated=set();art=set()
    for idx,sid,k,day,end,gp,assets,r,c,fp,cur in q("""select ordinal,security_id,dimension,date,reportperiod,gp,assets,revenue,cor,fiscalperiod,currency from prior""").fetchall():
        if idx not in need:continue
        symbol=roster[sid][1]
        key=(symbol,k,day,end)
        check(key not in expected,'主键')
        expected[key]=(idx,gp,assets,r,c,fp,cur)
        restated.add((symbol,'MR'+k[-1],end))
        if idx in anchors:art.add((symbol,'ART',day,end))
    check(len(expected)==len(need),'原件键')
    raw={};mr={};trailing={}
    for i,(ticker,k,day,end,gp,assets,r,c,fp,fx,updated) in source(pins,'fundamentals'):
        key=ticker,k,day,end
        if key in expected:
            idx,g,a,rev,cor,fiscal,cur=expected[key]
            check((g,a,rev,cor,fiscal)==(gp,assets,r,c,fp),'原值变化')
            sid=by_symbol[ticker];j,_,code=roster[sid]
            check(idx not in raw,'重复')
            raw[idx]=(sid,j,i,day,end,gp,assets,cur!=code,(ticker,'MR'+k[-1],end),key,fx,updated)
        if key in art:
            check(key not in trailing,'多份滚动');trailing[key]=(i,gp,assets)
        if (ticker,k,end) in restated:
            check((ticker,k,end) not in mr,'多份重述');mr[ticker,k,end]=(i,day,gp,assets,fx,updated)
    check(set(raw)==need and set(trailing)==art,'原始覆盖')
    print('原始行、重述、末期',len(raw),len(mr),len(trailing),flush=True)
    path=tmp/'index.csv'
    with path.open('w',newline='') as out:
        emit=csv.writer(out).writerow;emit(['idx','master_row','ar_row','mr_row','art_row'])
        for idx,sid,end,day,k,gp,asset,review,mday,mgp,ma,mfx,mupd,fx,upd in q("""select idx,security_id,reportperiod,day0,dim,ar_gp,ar_assets,currency_review,
            mr_date,mr_gp,mr_assets,mr_fx,mr_updated,fxusd,d005_updated from link""").fetchall():
            x=raw[idx];m=mr.get(x[8],(None,)*6)
            check((sid,day,end,gp,asset,review)==(x[0],*x[3:8]) and k==x[9][1] and (fx,upd)==x[-2:] and
              (mday,mgp,ma,mfx,mupd)==m[1:],'独立版本')
            emit([idx,x[1],x[2],m[0],trailing[(x[9][0],'ART',day,end)][0] if idx in anchors else None])
    q('create temp table positions as select * from read_csv(?,header=true,all_varchar=true)',[str(path)])
    path.unlink()
    seen={(sid,d,k):(ids,direct,end,filed,total,g,a,result) for sid,d,k,ids,direct,end,filed,total,g,a,result in
        q('select security_id,d,dim,ids,direct,last_end,end_file,total,art_gp,art_assets,result from roll').fetchall()}
    groups={}
    for sid,d,route,req,annual,quarter in q(sql).fetchall():
        for k in req:
            ids=annual if k=='ARY' else quarter
            rows=[raw[r] for r in ids]
            check(all(x[0]==sid and x[3]<=d for x in rows) and [x[4] for x in rows]==sorted(set(x[4] for x in rows)),'时期')
            last=rows[-1];day,end=last[3:5]
            total=sum(Decimal(x[5]) for x in rows) if all(x[5] for x in rows) else None
            if k=='ARY':g=a=None;result='ANNUAL'
            else:
                _,g,a=trailing[last[9][0],'ART',day,end]
                result='INCOMPLETE' if total is None else 'EQUAL' if total==Decimal(g) else 'DIFFERENT'
            check(seen.pop((sid,d,k))==(ids,k==route,end,day,total,g,a,result),'季度总额或末期')
            groups[result]=groups.get(result,0)+1
    check(not seen,'多出窗口')
    return dict(keys=len(raw),mr=len(mr),trailing=len(trailing),groups=groups)
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    check(sha(ORIGINAL)=='4f9cfc3a4083dab4a439211df122fa6ad72f5add1253362a9b5352ec5c7c1f79'
        and sha(FREEZE)=='de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df','依据')
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins={str(ORIGINAL):sha(ORIGINAL),str(FREEZE):sha(FREEZE)}
        for n,k,_ in TABLES:
            p=W/(n+'.parquet');pins[str(p)]=read(ORIGINAL)['files'][p.name]
            check(sha(p)==pins[str(p)],'文件')
            db.read_parquet(str(p)).create_view(k)
        stats=recheck(db,pins,Path(tmp))
        files=persist(db,Path(tmp),[('原始行号','positions','idx')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,policy=POLICY,
          files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
