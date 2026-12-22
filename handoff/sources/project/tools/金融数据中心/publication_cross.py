"""Exact event identifiers, independent of edition date. Dates are separate from filing and receipt."""
import gzip,re,csv,sys,datetime as dt
from email.utils import parsedate_to_datetime
from zoneinfo import ZoneInfo
from publication_followup import follow,OUT as LOGS,BIND,OLD,OLD_HASH
from publication_index import (M,V,WORK,MANUAL,PLAN,RULE,Path,read,sha,guard,check,save_new,external_output_lock,
           connect,TemporaryDirectory,persist,prepare,check_file,path,receipt,quarter,pin,POLICY as BASE)
from publication_days import inputs
SCRIPT=Path(__file__)
HOME=WORK/'V2.2公开索引跨日复验'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='使用受理时间、正式申报日期、真实每日清单名称和归档修改时间四个不同字段核对首批共同时间约束。',
 输入='冻结首轮受理日匹配及第二轮跨日索引，全分母月度财报与历史市场资格。先读 T7 原件，不改原证据。',
 判断规则='按申报号、主体、申报类型、登记日及路径精确反查所有已取得的每日清单。多行不选，多日期或相互冲突不回退。档案时间必须在受理后、截止前且和该纽约清单同日。首发日期和供应商时间保持未知。',
 输出='实际日清单及原文行、财报逐引用及全月度、场所申报及实际观察期覆盖、同一键从上轮到本轮的前后差异。',
 独立验收='重新从文本索引取行号，以 SQL 复核目标集，单独验证晚收与次日发布、重复、受理与当天收盘后、目录修订等边界。',
 修复边界='本轮只修正事后检索范围，不能用后出文件倒填历史选择。未找到登记日或同主体只记未命中，不证明没申报。',
 完成条件='两轮同分母核对、所有窗口与时区边界复验。只登记披露清单线索，不单凭此授予使用资格。')
def evidence(db,logp):
    with connect() as test:
        cfg=follow(test)
    pins=prepare(db)
    pin(pins,OLD,OLD_HASH)
    pin(pins,BIND,read(logp)['binding'])
    check(read(BIND)==cfg,'队列')
    pin(pins,logp,sha(logp));pin(pins,SCRIPT,sha(SCRIPT))
    check(logp.parent==LOGS and re.fullmatch('覆盖-[0-9a-f]{16}.json',logp.name),'历史版本')
    import hashlib,json
    data=read(logp)
    check(hashlib.sha256(json.dumps(data,sort_keys=True).encode()).hexdigest()[:16]==logp.stem.split('-')[1]
        and set(data['days'])==set(cfg['queue']),'原包')
    for n,t in [('引用','old_claims'),('月末','old_month'),('登记','old_legs'),('观察命中','old_hits'),('索引行','old_items')]:
        f=OLD.parent/(n+'.parquet')
        db.read_parquet(pin(pins,f,read(OLD)['files'][f.name])).create_view(t)
    for k,h in data['files'].items():
        check(check_file(k)==h,'文件')
        pin(pins,receipt(k),h);pin(pins,path(k),read(receipt(k))['sha256'])
    return data,pins
def index(db,log):
    q=db.execute
    q("""create temp table focus as select distinct adsh from req where adsh is not null union select adsh from s""")
    keys={t.encode() for t, in q('select adsh from focus').fetchall()}
    q("""create temp table items(edition varchar, pos integer,company varchar,form varchar,filed varchar,adsh varchar,owner0 varchar)""")
    q('create temp table calendars(edition varchar,src varchar,modified timestamptz,original_day boolean,n integer)')
    for d,(state,k) in sorted(log['days'].items()):
        if state!='ARCHIVED':continue
        meta=read(receipt(k))
        check(k.startswith(quarter(d)+'/master.'+d.replace('-','')+'.idx'),'日期')
        stamp=parsedate_to_datetime(meta['modified'])
        local=stamp.astimezone(ZoneInfo('America/New_York'))
        raw=path(k).read_bytes()
        if k.endswith('.gz'):raw=gzip.decompress(raw)
        head=raw.split(b'CIK|Company Name|Form Type|Date Filed|File Name',1)[0]
        found=re.search(rb'Last Data Received:\s*([A-Z][a-z]+ +\d+, \d+)',head)
        check(found and dt.datetime.strptime(found[1].decode(),'%b %d, %Y').date().isoformat()==d and
           b'Daily Index of EDGAR Dissemination Feed' in head,'日清单')
        hits=[];n=0
        for pos,line in enumerate(raw.split(b'\n'),1):
            if not line[:1].isdigit():continue
            n+=1
            adsh=line.rstrip(b'\r')[-24:-4]
            if adsh not in keys:continue
            cols=line.decode('latin1').strip().split('|')
            id0,name,form,filed,link=cols
            owner=link.split('/')[-2]
            check(id0.isdigit() and owner.isdigit() and link=='edgar/data/'+owner+'/'+adsh.decode()+'.txt','路径')
            hits.append((d,pos,id0.zfill(10),form,filed,adsh.decode(),owner.zfill(10)))
        check(n==raw.count(b'|')//4-1,'行数')
        q('insert into calendars values (?,?,?,?,?)',[d,k,stamp,local.date().isoformat()==d,n])
        if hits:q('insert into items select '+','.join(['unnest(?)']*7),[list(v) for v in zip(*hits)])
    check(not q("""select * from old_items except all select * from items limit 1""").fetchall(),'丢失初版行')
    check(q("select count(*) from calendars").fetchall()==[(log['stats']['dates']['ARCHIVED'],)],'全日期')
    q("""create temp table evidence0 as select i.*,c.modified,c.original_day,count(*) over(partition by adsh) occurrences
      from items i join calendars c using(edition)""")
    q("""create temp table keys0 as select adsh,company,form,filed, min(edition) edition,min(pos) pos,
        min(modified) modified,bool_and(original_day) original_day,count(*) n,max(occurrences) occurrences
        from evidence0 where owner0=company group by 1,2,3,4""")
    q('create temp table present as select distinct adsh from items')
def classify(pub,alias,clock):
    return f"""case when {alias}.adsh is null then 'NO_LINK'
       when {pub}.adsh is null then 'NOT_SEEN'
       when k.adsh is null then 'KEY_CONFLICT'
       when k.n>1 or k.occurrences>1 then 'MULTIPLE'
       when not k.original_day then 'OTHER_VINTAGE'
       when k.modified < {clock} then 'BEFORE_RECEIPT'
       when {clock} is null then 'NO_RECEIPT'
       else 'DATED_VERSION' end"""
def apply(db):
    q=db.execute
    q("""create temp table claims as with data as (
        select x.security_id,x.d,x.idx,x.ticker,x.adsh,x.cik,x.form,x.filed,x.cutoff,x.amount_state,
          prev.finding old_state,k.edition,k.pos,k.modified,k.occurrences,
          a.receipt,x.strict_key,"""+classify('p','x','a.receipt')+""" state0
        from req x join old_claims prev using(security_id,d,idx) join a using(idx)
        left join present p on p.adsh=x.adsh left join keys0 k on k.adsh=x.adsh and k.company=x.cik and
           k.form=x.form and k.filed=replace(x.filed,'-',''))
       select *,case when adsh is not null and not strict_key then 'IDENTITY_REVIEW'
        when state0!='DATED_VERSION' then state0 when modified>cutoff then 'AFTER_CUTOFF' else 'VERSION_BY_CUTOFF' end finding,
        false eligible from data""")
    q("""create temp table months as with c as (select security_id,d,count(*) n,
         countif(finding='VERSION_BY_CUTOFF') early_n,countif(finding='OTHER_VINTAGE') refiled_n,
         countif(finding='NOT_SEEN') absent_n,countif(finding='AFTER_CUTOFF') late_n,
         max(modified) filter(finding='VERSION_BY_CUTOFF') last_index from claims group by 1,2)
         select x.security_id,x.d,x.amount_state,x.phase,x.reason,x.cutoff,c.* exclude(security_id,d),o.indexed_all old_all,
         coalesce(c.n=c.early_n and c.n>0,false) indexed_all,false eligible
         from o x left join c using(security_id,d) join old_month o using(security_id,d)""")
    q("""create temp table legs as select l.id,l.ref,l.dt,l.adsh,l.anchor,l.company,l.form,l.sym,l.type0,l.stamp0,
         l.finding old_state,t.filed,k.edition,k.pos,k.modified,k.occurrences,"""+classify('p','l','l.stamp0')+""" finding
         from old_legs l join ts t on t.adsh=l.adsh and t.company=l.company and t.form=l.form
         left join present p on p.adsh=l.adsh left join keys0 k on k.adsh=l.adsh and k.company=l.company
            and k.form=l.form and k.filed=t.filed""")
    q("""create temp table tally as select id,ref,count(*) links,countif(finding='DATED_VERSION') exact_links,
       max(modified) filter(finding='DATED_VERSION') latest0,
       countif(finding='OTHER_VINTAGE') revision_count,countif(edition!=dt) changed_day from legs group by 1,2""")
    q("""create temp table impacts as select a.id,a.d,a.monthly,a.asof_day,a.outside0,a.ref,a.kind,a.rel,
      c.cutoff_utc::timestamptz cutoff,x.links,x.exact_links,x.latest0,x.revision_count,x.changed_day,
      case when a.ref is null then 'NO_PRIOR' when x.links is null then error('missing link')
      when x.links!=x.exact_links then 'PENDING'
      when c.cutoff_utc is null or x.latest0 is null then error('missing cutoff or index timestamp')
      when x.latest0>c.cutoff_utc::timestamptz then 'AFTER_CUTOFF' else 'VERSION_BY_CUTOFF' end finding,
      old.finding old_state,false eligible from a0 a join clock0 c using(d,monthly,asof_day)
      left join tally x using(id,ref) left join old_hits old using(id,d,monthly)""")
    q("create temp table hits as select * from impacts where exact_links>0 or revision_count>0 or old_state is not null")
    check(not q("""select 1 from impacts where finding in ('VERSION_BY_CUTOFF','AFTER_CUTOFF')
        and ((latest0<=cutoff) is distinct from (finding='VERSION_BY_CUTOFF')) limit 1""").fetchone(),'跨版本截止误判')
    check(q('select count(*),count(distinct(id,ref,adsh,anchor)) from legs').fetchall()==[(455916,455916)],'场所分母')
    check(q('select count(*),count(distinct(security_id,d,idx)) from claims').fetchall()==[(660964,660964)],'财报分母')
    check(q('select count(*),count(distinct(security_id,d)),count(n),sum(n) from months').fetchall()==[(346942,346942,210700,660964)],'月度分母')
    check(q('select count(*),count(distinct (id,d,monthly)),count(ref),countif(outside0) from impacts').fetchall()==[(8823530,8823530,4667003,1210841)],'场所时钟')
def counts(db):
    stats={}
    for k,sql in [
        ('files','select original_day,count(*),sum(n) from calendars group by 1 order by 1'),
        ('legs','select finding,count(*),countif(old_state=\'ABSENT_IN_DAY\'),countif(old_state=\'DIFFERENT_FILING\'),countif(dt!=edition) from legs group by 1 order by 1'),
        ('claims','select finding,count(*),countif(old_state=\'ABSENT_IN_DAY\') from claims group by 1 order by 1'),
        ('venues','select outside0,finding,count(*),countif(kind=\'NASDAQ_COMMON_HINT\'),countif(old_state=\'VERSION_BY_CUTOFF\') from impacts group by 1,2 order by 1,2'),
        ('gp','select amount_state,count(*),countif(indexed_all),countif(old_all) from months group by 1 order by 1')]:
        stats[k]=[list(r) for r in db.execute(sql).fetchall()]
    return stats
def run(logp):
    dest=HOME/sha(logp)[:16]
    guard(dest,6<<30);dest.mkdir(parents=True,exist_ok=True)
    with connect() as db, TemporaryDirectory(dir=dest) as tmp:
        db.execute("set timezone='UTC'")
        log,pins=evidence(db,logp)
        index(db,log);apply(db)
        stats=counts(db)
        out=persist(db,Path(tmp),[('每日清单','calendars','edition'),('原文位置','items','edition,pos'),('实际引用','claims','security_id,d,idx'),
            ('月末覆盖','months','security_id,d'),('场所映射','legs','id,ref,adsh,anchor'),('观察位置','hits','id,d,monthly')])
        for k,h in out.items():
            p=dest/k
            if not p.exists():(Path(tmp)/k).rename(p)
            check(sha(p)==h,'文件回读')
        check(all(sha(Path(k))==h for k,h in pins.items()),'输入变化')
        p=dest/'跨日映射.json'
        print(p,save_new(p,dict(source=pins,log=str(logp),version=RULE,plan=sha(PLAN),snapshot=V,manual=sha(MANUAL),files=out,
            stats=stats,policy=POLICY,eligible=False,applied=False)),stats,flush=True)
if __name__=='__main__':
    check(len(sys.argv)==2 and re.fullmatch('[0-9a-f]{16}',sys.argv[1]),'日清单版本')
    with external_output_lock(M/'披露跨日验收.lock'):run(LOGS/('覆盖-'+sys.argv[1]+'.json'))
