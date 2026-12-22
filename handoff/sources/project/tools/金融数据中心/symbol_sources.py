"""Independent version-specific symbol evidence. Do not rewrite or infer continuity from this registry."""
import io,csv,json,re,zipfile
from pathlib import Path
from collections import Counter,defaultdict
from center import M,V,check,guard,sha,read,external_output_lock
from evidence import save_new,acquisition
from governance import PLAN,RULE,WORK,SNAP
from security_timeline import FILES
from security_sources import RAW
from sec_snapshot import PACKAGE,RECEIPT
from version_delta import OLD,OUT as DELTA
from vintage_restore import OUT as HISTORY,POLICY as BASE
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'代码变动与复用'/sha(SCRIPT)[:16]
POLICY=dict(BASE,
  目标='逐包区分同号换码、旧代码被另一证券复用、跨表刷新不同步和主档缺失。对照 SEC 两版披露索引。',
  范围='三份主档全部表和键。逐一检查变更的身份、证券种类、交易场所、退市状态和发行人编号。仅按表内同一编号提出对应关系。',
  业务边界='机构编号与证券编号分离。无准确归档时刻的版本仅可作平行对照。交易事件、查到的代码和披露主体均不能单独确定上市资格、交易日或连续性。',
  输入='三份供应商主档原件、已回放公司行动、SEC 两份 submissions.zip 对应全部受影响的 CIK 主文件。',
  输出='变化前后原行号、代码、分类、身份冲突、事件日期、主体代码和市场列表及档案来源。',
  判断规则='先比角色和永久编号，再反查旧码在当前主档是否另指他人。全部同名事件均保留，特别是退市后标识符和同一代码多次更改。',
  核验依据='核原始 ZIP 字段和摘要，主档每个角色内编号及代码唯一。双向检查键增删，反查 SEC 成员和行动原字段。',
  异常分类='多码、复用、退市、主体缺证、缺事件或多个事件、只见一侧、同源内冲突。',
  修复方法='从原主档、交易所通知及申报封面核对真实生效时间、市场、证券类别、权利及交易连续性。',
  修复边界='不修改价格，不复用更名关系替别的表推定身份，不以新代码倒填当时显示代码。缺证保留。',
  独立验收='以归档恢复程序和独立 SQL 连接核对逐对差异，再从原申报文件复读证券及交易所信息。',
  完成条件='身份变动可追溯，代码复用保留双向关系和待核状态。每项真实资格须另有历史证据。')
KEYS=('name','ticker','exchange','isdelisted','category','secfilings','cusips','figi')
IDENTITY=KEYS[:6]
def archives(table):
    files=read(OLD)
    live=read(HISTORY/table/'清单.json')
    selections={}
    for p,ref in sorted(files.items()):
        if Path(p).stem!=table:continue
        label='base' if '12-01' in p else 'additional'
        check(label not in selections and ref['sha256'] in live['archives'],table)
        selections[label]=dict(path=p,digest=ref['sha256'],at=read(HISTORY/table/ref['sha256']/'版本.json')['received']['completed'])
    selections['snapshot']=dict(path=read(SNAP)[table]['path'],digest=live['current'],at=live['received'])
    return selections

def load_master(ref,columns):
    f=Path(ref['path'])
    check(sha(f)==ref['digest'],'主档漂移')
    records={}
    reverse={}
    with zipfile.ZipFile(f) as z:
        member,=z.namelist()
        with io.TextIOWrapper(z.open(member),encoding='utf-8-sig',newline='') as stream:
            lines=csv.DictReader(stream,strict=True)
            check(lines.fieldnames==columns,'主档字段')
            for ordinal,r in enumerate(lines):
                role,num,t=r['table'],r['permaticker'],r['ticker']
                check(role and num and t and (role,num) not in records and (role,t) not in reverse,'角色键非唯一')
                cik=re.search('CIK=([0-9]{10})$',r['secfilings'])
                check(not r['secfilings'] or cik,'CIK')
                records[role,num]=dict(ordinal=ordinal,cik=cik[1] if cik else None,**{k:r[k] for k in KEYS})
                reverse[role,t]=num
    return records

def aliases(records):
    by_id=defaultdict(set)
    by_name=defaultdict(set)
    for (role,num),row in records.items():
        if role=='holdings_investor':continue
        by_id[num].add(row['ticker'])
        by_name[row['ticker']].add(num)
    check(all(len(v)==1 for v in by_name.values()),'跨证券复码')
    return {n:sorted(v) for n,v in by_id.items() if len(v)>1},{k:next(iter(v)) for k,v in by_name.items()}

def claims():
    p=FILES/'区间.json'
    f=FILES/'edges.parquet'
    check(read(p)['files'][f.name]==sha(f),'行动源')
    out=defaultdict(list)
    with connect() as d:
        for symbol,dt,sec,kind,code,phase in d.execute("""select ticker,date,security_id,action,contraticker,phase from read_parquet(?)
          where action in ('tickerchangefrom','tickerchangeto','delisted','exchangefrom','exchangeto','bankruptcyliquidation',
            'spacmerger','mergerfrom','mergerto','listed','initiated','split') order by all""",[str(f)]).fetchall():
            out[sec].append([symbol,dt,kind,code,phase])
    return out

def sides(earlier,later,label,actions):
    multi,oldnames=aliases(earlier)
    nowmulti,names=aliases(later)
    reused={k:[n,names[k]] for k,n in sorted(oldnames.items()) if k in names and names[k]!=n}
    rows=[]
    tracked=set()
    groups=Counter()
    for role,n in sorted(set(earlier)|set(later)):
        a=earlier.get((role,n))
        b=later.get((role,n))
        delta=[k for k in KEYS if a and b and a[k]!=b[k]]
        status=('ADDED' if not a else 'ABSENT' if not b else 'RENAMED' if 'ticker' in delta else 'OTHER' if delta else 'NO_CHANGE')
        groups[status]+=1
        if status=='NO_CHANGE':continue
        sec='SHARADAR:'+n if role!='holdings_investor' else None
        follow=status!='OTHER' or bool(set(IDENTITY)&set(delta))
        if follow:tracked.update(z['cik'] for z in (a,b) if z and z['cik'])
        matches=[]
        if status=='RENAMED' and sec:
            matches=[e[1] for e in actions[sec] if e[2]=='tickerchangefrom' and e[3]==a['ticker'] and e[0]==b['ticker']]
        rows.append(dict(role=role,number=n,status=status,before=a,after=b,delta=delta,sec_review=follow,
           reused_by=reused.get(a['ticker']) if a and sec else None,change_dates=matches,eligible=False))
    return dict(source=label,observed=len(earlier),current=len(later),by_role=groups,old_multiple=multi,
            new_multiple=nowmulti,reused=reused,changes=rows),tracked

def profiles(root,ids):
    out={}
    with zipfile.ZipFile(root) as z:
        for c in sorted(ids):
            member='CIK'+c+'.json'
            if member not in z.NameToInfo:
                out[c]=None
                continue
            doc=json.loads(z.read(member))
            check(int(doc['cik'])==int(c),'申报主体')
            out[c]=dict(member=member,crc=z.getinfo(member).CRC,name=doc.get('name'),
              symbols=doc.get('tickers'),venues=doc.get('exchanges'),former=doc.get('formerNames'))
    return out

def run():
    guard(OUT)
    proof=acquisition()
    refs=archives('tickers')
    first=RAW/'submissions.zip'
    meta=Path(str(first)+'.meta.json')
    a,b=read(meta),read(RECEIPT)
    check(a['http_status']==200 and a['sha256']==sha(first) and b['crc'] and b['digest']==sha(PACKAGE) and
          b['source']==sha(PACKAGE.parent/'来源.json') and b['version']==V,'SEC 检验')
    check(set(refs)=={'base','additional','snapshot'} and refs['snapshot']['digest']==proof['tables']['tickers']['sha256'],'主档版本')
    scope=dict(snapshot=V,version=RULE,plan=sha(PLAN),script=sha(SCRIPT),policy=POLICY,masters=refs,
        sec=[dict(path=str(first),sha256=a['sha256'],metadata=sha(meta),acquired=a['downloaded_at_utc']),
             dict(path=str(PACKAGE),sha256=b['digest'],metadata=sha(RECEIPT),release=read(PACKAGE.parent/'来源.json')['release'])],
        source=sha(FILES/'区间.json'),archive=sha(HISTORY/'tickers/清单.json'),earlier=sha(OLD),inventory=sha(SNAP))
    OUT.mkdir(exist_ok=True,parents=True)
    stored={'范围.json':save_new(OUT/'范围.json',scope)}
    columns=read(SNAP)['tickers']['fields']
    latest=load_master(refs['snapshot'],columns)
    actions=claims()
    tracked=set()
    stats={}
    for label in ('base','additional'):
        registry,need=sides(load_master(refs[label],columns),latest,label,actions)
        name=label+'.json'
        stored[name]=save_new(OUT/name,registry)
        tracked.update(need)
        stats[label]={k:v for k,v in registry.items() if k!='changes'}
        d=read(DELTA/'tickers'/refs[label]['digest']/'版本差异.json')
        s=registry['by_role']
        check(d['old']==registry['observed'] and d['current']==registry['current'] and
              s['ABSENT']+s['RENAMED']==d['delta'].get('OLD_ONLY',0) and
              s['ADDED']+s['RENAMED']==d['delta'].get('NEW_ONLY',0),'主键增减')
    for name,src in [('SEC初次.json',first),('SEC后续.json',PACKAGE)]:
        stored[name]=save_new(OUT/name,profiles(src,tracked))
    check(sha(SCRIPT)==scope['script'],'程序漂移')
    out=OUT/'主档比对.json'
    doc=dict(snapshot=V,version=RULE,plan=sha(PLAN),files=stored,stats=stats,ciks=len(tracked),eligible=False)
    print(out,save_new(out,doc),stats,len(tracked),flush=True)
if __name__=='__main__':
    with external_output_lock(M/'主档沿革.lock'):run()
