"""Extract income-statement presentation rows and corresponding numeric facts from bound local SEC quarters."""
import csv,hashlib,sys,zipfile
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock,Path
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from research_gp_fields import REPORT as ROLES,DEST as F,PROOF,VERSION,BATCH,POLICY as BASE
from research_gp_bridge import REPORT as PRIOR
from research_gp_packages import persist
from security_sources import RAW
from fiscal_numeric import OUT as NUM
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
INDEX=OUT/'范围.json'
REPORT=OUT/'利润表原行.json'
POLICY=dict(BASE,目标='核对历史输入在原申报中的实际列报位置。区分公司列报的合计、组成项和原来未选取的标签。',
 范围='原有已出值分支中通过申报号关联的全部季包。原始利润表和综合收益表，保留当期合并口径、不同币种、季度或年度、空白及同名行。',
 输入='原有SEC季度ZIP的pre.txt、num.txt和已验证申报号。只读固定版本，不访问外部接口。',
 输出='按季保存原件定位、表单序号、行号、行名、符号和金额；保留无数字的展示行及缺项。',
 判断规则='展示表与数字表按申报、概念及版本关联，数字表限制对应季度包期末和单季、全年。禁止用近似名称、最新报告或分部数字填空。',
 业务边界='展示名称不证明经济口径完全相同。报告日期不是取得时间。展示顺序不能代替主体、单位、历史版本或独立证据。',
 独立验收='完整原包及成员校验，核对NUM全量记录数和原始位置，独立从原ZIP复查代表季度和边界，核算关联遗漏。',
 失败恢复='按季度隔离，完成后原子保存。复查现有分区摘要，校验不同即停，规则改变另版。',
 完成条件='目标季包逐件定位；每季核对来源、金额和回读。原始和待核状态不变。')
PRE='adsh report line stmt inpth rfile tag version plabel negating'.split()
NUMBER='adsh tag version ddate qtrs uom segments coreg value footnote'.split()
def scope(db):
    refs={PRIOR:'aeba3f2d83e14dbe94731ef0571ad71f2f942bdde3ff6d3dbf0a3ce95476b17d',
      ROLES:'3b2056f2582991da063750c63a77ddcabe45b45ef7094ddf6fe931ee4b84ce0a',
      PROOF:'ee4ae05f415057c0c62126d5977b8488d110e2ed61a27fc9ad677a56aad3d28a',
      NUM/'范围.json':'3ab906831c5a15bd1cb018a49b41e68c6ec6b2d20b2b8fee459d509b0cfd651a'}
    f=BATCH/'申报定位.parquet'
    refs[f]=read(PROOF)['source'][str(f)]
    check(all(sha(k)==h for k,h in refs.items()),'来源')
    db.read_parquet(str(f)).create_view('loc')
    db.execute("""create temp table targets as select distinct package,adsh,period from loc where package is not null
                  and used_count>0 and via='SEC_ID'""")
    keys={k:n for k,n in db.execute("select package,count(*) from targets group by 1 order by 1").fetchall()}
    check(len(keys)==50 and sum(keys.values())==108976,'样本')
    cfg=read(NUM/'范围.json')['sources']
    return dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,policy=POLICY,targets=keys,
      source={str(k):h for k,h in refs.items()},archives={k:cfg[k+'.zip']['sha256'] for k in keys})
def archive(k):
    return RAW/'fsds'/(k+'.zip')
def load(z,db,tmp,name,cols):
    p=tmp/(name+'.txt');h=hashlib.sha256()
    with z.open(p.name) as src,p.open('xb') as out:
        while block:=src.read(1<<20):
            h.update(block);out.write(block)
    check(p.stat().st_size==z.getinfo(p.name).file_size,'解压长度')
    db.execute(f"""create or replace temp table {name} as select * from read_csv(?,delim='\\t',quote='"',escape='"',
       header=true,all_varchar=true,strict_mode=true,nullstr='__NO_NULL_64__',parallel=false) with ordinality""",[str(p)])
    check(db.sql('select * from '+name).columns==cols+['ordinality'],'字段')
    p.unlink()
    n,start,end=db.execute(f'select count(*),min(ordinality),max(ordinality) from {name}').fetchall()[0]
    check(start==1 and n==end,'序号')
    return [h.hexdigest(),n]
def extract(k,db,cfg,tmp):
    raw=archive(k)
    check(sha(raw)==cfg['archives'][k],'原件变动')
    q=db.execute
    q('create or replace temp table wanted as select adsh,period from targets where package=?',[k])
    with zipfile.ZipFile(raw) as z:
        pre=load(z,db,tmp,'pre',PRE)
        q("""create or replace temp table lines as select pre.*,wanted.period from pre join wanted using(adsh)
           where stmt in ('IS','CI')""")
        q("drop table pre")
        number=load(z,db,tmp,'num',NUMBER)
        num=read(NUM/'范围.json')['sources'][k+'.zip']['members']['num.txt']
        check(number==[num['sha256'],num['rows']],'全量数字成员')
        q("""create or replace temp table amounts as select * from num n semi join lines p on n.adsh=p.adsh
           and n.ddate=p.period and n.tag=p.tag and n.version=p.version
           where qtrs in ('1','4') and coreg='' and segments=''""")
        q('drop table num')
    files=persist(db,tmp,[('列报','lines','ordinality'),('原数','amounts','ordinality')])
    counts=list(q("""select (select count(*) from wanted),(select count(distinct adsh) from lines),
      (select count(*) from lines),(select count(distinct adsh) from amounts),(select count(*) from amounts)""").fetchall()[0])
    check(counts[0]==cfg['targets'][k] and counts[3]<=counts[1]<=counts[0],'申报范围')
    save_new(tmp/'回读.json',dict(binding=sha(INDEX),archive=cfg['archives'][k],key=k,pre=pre,num=number,
        files=files,counts=counts,eligible=False))
def audit(k,cfg):
    folder=OUT/k;ref=folder/'回读.json';r=read(ref)
    check(r['binding']==sha(INDEX) and r['archive']==cfg['archives'][k] and r['key']==k and
      all(sha(folder/n)==h for n,h in r['files'].items()),'分区变化 '+k)
    return r
def run(requested):
    guard(OUT,8<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db:
        cfg=scope(db);binding=save_new(INDEX,cfg)
        check(set(requested)<=set(cfg['targets']),'季度参数')
        totals=[0]*5;parts={}
        for k in requested or cfg['targets']:
            guard(OUT,8<<30)
            if not (OUT/k).exists():
                with TemporaryDirectory(dir=OUT) as t:
                    tmp=Path(t);extract(k,db,cfg,tmp);tmp.rename(OUT/k)
            else:check(sha(archive(k))==cfg['archives'][k],'原包变化')
            r=audit(k,cfg);parts[k]=sha(OUT/k/'回读.json')
            totals=[a+b for a,b in zip(totals,r['counts'])]
            print(k,r['counts'],flush=True)
        if not requested:
            check(totals[0]==108976 and len(parts)==50,'总表')
            doc=dict(binding=binding,parts=parts,totals=totals,eligible=False,applied=0)
            print(REPORT,save_new(REPORT,doc),totals,flush=True);check(read(REPORT)==doc,'总表回读')
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run(sys.argv[1:])
