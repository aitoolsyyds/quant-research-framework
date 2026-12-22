import csv, datetime, hashlib, json, os, re, shutil, sqlite3, sys, time, urllib.request, urllib.parse, urllib.error, zipfile
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from quant_results_volume import ROOT, require_external_output, external_output_lock
O=ROOT/'金融数据中心'
M=O/'00_执行管理'
V='20261213-r1'
S=O/'01_原始数据源/Sharadar'
A='https://api.sharadar.com/v1.0/'
P=Path(__file__).with_name('执行手册.md')
B=Path('因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01')
PREV=ROOT/'因子历史库/公共输入/Sharadar-API核对/20261212'
def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()
def sha(p):
    with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def check(ok,msg):
    if not ok: raise ValueError(msg)
def guard(path=O,space=0):
    require_external_output(path)
    check(os.environ.get('TMPDIR')==str(ROOT/'.临时计算'),'volume wrapper required')
    check(shutil.disk_usage(O).free>space+2**30,'insufficient space')
def write(p,obj):
    guard(p)
    tmp=p.with_suffix(p.suffix+'.writing')
    with tmp.open('w') as f:
        json.dump(obj,f,ensure_ascii=False,indent=2)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(p)
def read(p):
    return json.loads(p.read_text())
def fetch(url):
    with urllib.request.urlopen(url,timeout=45) as r:return r.read()
def address(t):
    key=(Path.home()/'.config/quant-research/sharadar.key').read_text().strip()
    check(key and re.fullmatch('[a-z0-9_]+',t),'credential or table')
    return A+'data/'+t+'?'+urllib.parse.urlencode(dict(api_key=key,years='full'))
class Probe(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,req,fp,code,msg,headers,newurl):
        return None
def access(t):
    try:
        with urllib.request.build_opener(Probe()).open(address(t),timeout=25) as r:
            return 'DIRECT_ZIP' if r.read(2)==b'PK' else 'UNEXPECTED'
    except urllib.error.HTTPError as e:
        if e.code in (302,303,307) and e.headers.get('Location','').startswith('https://'):return 'SIGNED_REDIRECT'
        return 'HTTP_'+str(e.code)
def inventory():
    dest=S/'13_原始字段与接口定义'
    dest.mkdir(exist_ok=True,parents=True)
    index=json.loads(fetch(A+'schema'))
    tables=index['tables']
    check(len(set(tables))==index['count']==len(tables),'index')
    write(dest/'目录.json',index)
    groups='证券基础信息 股票行情 基金及其他产品行情 财务报表 每日基本面 公司行动 公司事件 内部人士交易 机构持仓 指数数据 价格统计指标 新增可访问接口'.split()
    names=re.findall(r'^\| D\d{3} \| (\w+) ',P.read_text(),re.M)
    mapping=dict(zip(names,[1,1,2,3,4,5,6,7,8,9,9,9,10,11],strict=True))
    data={}
    prior=M/'API接口总表.json'
    if prior.exists() and not (M/'冻结任务.json').exists():data=read(prior)
    check(not (M/'冻结任务.json').exists(),'already frozen')
    for n,t in enumerate(names+sorted(set(tables)-set(names)),1):
        if t in data and data[t]['access']=='SIGNED_REDIRECT' and t in tables:continue
        check(re.fullmatch('[a-z0-9_]+',t),'table')
        g=mapping.get(t,12)
        path=S/f'{g:02}_{groups[g-1]}'/t/V
        path.mkdir(exist_ok=True,parents=True)
        item=dict(id=f'D{n:03}',endpoint=A+'data/'+t,years='full',path=str(path/(t+'.zip')),version=V)
        if t in tables:
            sql=fetch(A+'schema/'+t+'?format=sqlite').decode()
            fields=re.findall(r'^\s+"(\w+)"\s+\w+',sql,re.M)
            key=re.search(r'PRIMARY KEY\s*\((.*?)\)',sql)
            pk=re.findall(r'"(\w+)"',key.group(1)) if key else read(B/'primary_keys.json').get(t,[])
            item['key_source']='schema' if key else 'candidate_pending_descriptions'
            check(fields and set(pk)<=set(fields),'schema')
            item.update(schema=sql,fields=fields,pk=pk,access=access(t),checked=now())
        else:item.update(access='NOT_LISTED')
        data[t]=item
        write(M/'API接口总表.json',data)
        print(t,item['access'],flush=True)
        time.sleep(.6)
    old={}
    for base in [B/'raw',PREV]:
        for p in base.glob('*.zip'):
            old[str(p)]=dict(bytes=p.stat().st_size,sha256=sha(p))
    write(M/'旧包清单.json',old)
def plan(db):
    inv=read(M/'API接口总表.json')
    check(set(read(S/'13_原始字段与接口定义/目录.json')['tables'])<=set(inv),'incomplete')
    frozen=M/'冻结任务.json'
    if frozen.exists():check(read(frozen)==inv,'inventory changed')
    else:write(frozen,inv)
    with db:
        for t,i in inv.items():
            db.execute("insert or ignore into jobs values(?,?,?,?,'PENDING','{}')",(i['id'],4,t,'03'))
        for k,s in re.findall(r'^\| (Q\d+) \| (.*?) \|',P.read_text(),re.M):
            db.execute("insert or ignore into jobs values(?,?,?,?,'PENDING','{}')",(k,6,s,'04/05'))
def status(db):
    for phase,title in [(4,'全量下载任务表'),(6,'数据核验任务表')]:
        rows=db.execute('select * from jobs where phase=? order by id',(phase,)).fetchall()
        with (M/(title+'.csv')).open('w',newline='') as f:
            w=csv.writer(f)
            w.writerow(['id','phase','task','dependency','state','evidence'])
            w.writerows(rows)
    print(db.execute('select phase,state,count(*) from jobs group by phase,state').fetchall())
def main():
    guard()
    check(sha(P)==sha(M/'八阶段实施计划.md') and sha(P) in Path('AGENTS.md').read_text(),'plan drift')
    if sys.argv[1] in ('offline-rebuild','verify-offline'):
        from offline_rebuild import launch
        check(len(sys.argv)==2,'offline recovery takes no additional arguments')
        first=sys.argv[1]=='offline-rebuild'
        launch('offline_rebuild.py' if first else 'verify_offline.py',first)
        return
    if sys.argv[1] in ('plan-quality','progress'):
        from governance import migrate,progress
        check(len(sys.argv)==2,'unexpected arguments')
        with external_output_lock(M/'中心.lock'):
            if sys.argv[1]=='plan-quality':migrate()
            progress()
        return
    if sys.argv[1]=='inventory' and (M/'冻结任务.json').exists():
        raise ValueError('Frozen inventory. Stage discovery in a new snapshot.')
    if sys.argv[1] in ('map-factor-inputs','verify-factor-inputs'):
        from input_map import build
        from verify_input_map import verify
        check(len(sys.argv)==2,'expected frozen scope')
        with external_output_lock(M/'映射.lock'):
            if sys.argv[1]=='map-factor-inputs':build()
            else:verify()
        return
    if sys.argv[1]=='status':
        with sqlite3.connect((M/'tasks.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
            for row in db.execute('select id,task,state from jobs order by id'):
                print(*row)
        return
    if sys.argv[1]=='verify-usage':
        from usage import verify
        with external_output_lock(M/'中心.lock'),external_output_lock(M/'跨表.lock'):verify()
        return
    if sys.argv[1]=='correct':
        check(len(sys.argv)==2,'only evidence-bound corrections are supported')
        from corrections import correct
        with external_output_lock(M/'更正.lock'),external_output_lock(M/'中心.lock'):correct()
        return
    if sys.argv[1]=='review-rows':
        from row_review import run
        from replay_rows import replay
        check(len(sys.argv)==2,'review covers the full frozen snapshot')
        with external_output_lock(M/'核验.lock'),external_output_lock(M/'中心.lock'):
            run()
            replay()
        return
    if sys.argv[1]=='verify-quality':
        from verify_quality import validate
        with external_output_lock(M/'核验.lock'),external_output_lock(M/'跨表.lock'),external_output_lock(M/'中心.lock'):validate()
        return
    if sys.argv[1]=='cross-check':
        from quality import scan
        inv=read(M/'冻结任务.json')
        selected=sys.argv[2:] or list(inv)
        check(set(selected)<=set(inv),'unknown table')
        with external_output_lock(M/'核验.lock'):
            for t in selected:scan(t,inv[t])
        return
    with external_output_lock(M/'中心.lock'),sqlite3.connect(M/'tasks.sqlite3') as db:
        db.execute('create table if not exists jobs(id text primary key,phase integer,task text,dependency text,state text,evidence text)')
        cmd=sys.argv[1]
        if cmd=='inventory':inventory()
        elif cmd=='plan':plan(db)
        elif cmd=='build-db':
            from catalog import build
            build()
        elif cmd=='preflight':print(O,shutil.disk_usage(O).free)
        elif cmd!="status":
            from jobs import run
            run(db,cmd,sys.argv[2:])
        status(db)
if __name__=='__main__':
    try:main()
    except urllib.error.URLError as e:sys.exit(type(e).__name__+' '+str(getattr(e,'code','')))
