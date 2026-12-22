"""Read the exact issuer and FIGI fields omitted by the earlier quantity-only 13F projection."""
from pathlib import Path
from tempfile import TemporaryDirectory
from xml.etree import ElementTree as ET
import hashlib,csv
from center import M,V,check,guard,sha,read,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from form13_direct import OUT as EARLY,raw_path
from form13_increment import OUT as LATE
from form13_unit_cohort import OUT as PRIOR,PROOF,REVIEW,HISTORY,DAY,config,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'机构申报原始证券名称'/sha(SCRIPT)[:16]/PRIOR.parent.name
REPORT=OUT/'原件核对.json'
POLICY=dict(BASE,目标='补齐季度原始申报的证券名称及 FIGI 线索。原序逐行核对，避免证券主档无法关联时丢弃整条记录。',
 输入='13F-HR 及其修订原文、原件与季度增量读取凭证、之前按报告重叠去重的持仓行。',
 范围='同一报告期的全部已取回申报，保留被替换和不可选版的原件。',
 输出='按原件及行序精确定位证券名称与 FIGI，其他字段引用已核的投影。',
 业务边界='不以申报名称或 FIGI 独自证明历史证券身份。缺标识照实保留。禁止将后续披露用于季度末决策。',
 判断规则='按申报号及原序号与上轮投影双向核对证券编号、类别、份额、金额、期权和其他管理人。新旧件重复时同一份附件只取一次。',
 容差='标识和数字原文完全一致。多标签或不可解 XML 显式报告。保留零与空值。',
 独立验收='全部申报与投影逐行核对，按历史管理人、原件与版本复查候选。')
def inputs():
    _,cfg=config()
    check(sha(PROOF)=='572d67c9bc73cd63abaa38913e4be39fe8b97b774e2527832e8e3ec2a8e175b8'
          and sha(PRIOR/'依据.json')==read(PROOF)['binding'] and read(PRIOR/'依据.json')==cfg,'原版分区')
    meta=dict(script=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,quarter=DAY,policy=POLICY,
              upstream=sha(PROOF),eligible=False)
    return cfg,meta
def sources(db,cfg):
    for name,group in [('older','originals'),('newer','changed')]:
        db.read_parquet(list(cfg[group]),hive_partitioning=False).create_view(name)
    db.execute("""create temp table src_lines as select * from older anti join
         (select distinct accession_number from newer) using(accession_number) union all select * from newer""")
def original(doc,new):
    a=doc['id'];c=doc['cik']
    p=raw_path(dict(accession=a,cik=c))
    s=(LATE if a in new else EARLY)/'逐件'/(c+'-'+a+'.json')
    check(sha(s)==doc['source'],'凭证 '+a)
    meta=read(s)['result']
    raw=p.read_bytes()
    check(hashlib.sha256(raw).hexdigest()==meta['raw'] and sha(p.with_suffix('.txt.json'))==meta['metadata'],'原件 '+a)
    frag=raw.split(b'<XML>')[2].split(b'</XML>')[0].strip()
    check(hashlib.sha256(frag).hexdigest()==doc['attachment'] and b'<!ENTITY' not in frag and b'<!DOCTYPE' not in frag,'XML '+a)
    return frag
def write(rows,names,docs,new):
    total=0
    for a in names:
        n=0
        for n,item in enumerate(ET.fromstring(original(docs[a],new)),1):
            d={node.tag.rsplit('}',1)[-1]:(node.text or '').strip() for node in item.iter() if not len(node)}
            tags=[node.tag.rsplit('}',1)[-1] for node in item]
            check(tags.count('nameOfIssuer')==1 and tags.count('figi')<=1,'名称字段 '+a)
            rows.writerow([a,n,d['nameOfIssuer'],d.get('figi',''),d['cusip'],d.get('titleOfClass',''),
                 d['value'],d['sshPrnamt'],d['sshPrnamtType'],d.get('putCall',''),d.get('otherManager','')])
        check(n==docs[a]['count'],'申报行数 '+a)
        total+=n
    return total
def compare(db,folder,names,docs,new):
    p=folder/'names.csv'
    with p.open('x',newline='') as f:
        w=csv.writer(f)
        w.writerow('accession_number ordinal issuer figi cusip titleofclass value sshprnamt sshprnamttype putcall othermanager'.split())
        count=write(w,names,docs,new)
    q=db.execute
    q("""create or replace temp table extra as select * from read_csv(?,header=true,all_varchar=true,
          nullstr='__never_a_security__',parallel=false,strict_mode=true)""",[str(p)])
    nums=q("""with prior as (select * from src_lines semi join extra using(accession_number))
          select count(*),count(distinct (accession_number,ordinal)),countif(x.cusip is null or s.cusip is null or
             (x.cusip,x.titleofclass,x.value,x.sshprnamt,x.sshprnamttype,x.putcall,x.othermanager) is distinct from
             (s.cusip,s.titleofclass,s.value,s.sshprnamt,s.sshprnamttype,s.putcall,s.othermanager))
          from prior s full join extra x using(accession_number,ordinal)""").fetchone()
    check(nums==(count,count,0),'投影不一致 '+str(nums))
    final=folder/'名称.parquet'
    q("""copy (select accession_number,ordinal,issuer,figi from extra order by accession_number,ordinal::int)
          to ? (format parquet,compression zstd)""",[str(final)])
    check(not q("""select 1 from extra x full join read_parquet(?) s using(accession_number,ordinal)
       where (x.issuer,x.figi) is distinct from (s.issuer,s.figi) limit 1""",[str(final)]).fetchall(),'新列')
    p.unlink()
    return dict(n=count,sha256=sha(final),names=names)
def run():
    guard(OUT,6<<30)
    cfg,meta=inputs()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'条件.json',meta)
    new=read(REVIEW/'异动申报.json')
    docs=read(HISTORY);docs.update(new)
    names=sorted(docs);parts={};paths=[]
    with connect() as db:
        sources(db,cfg)
        for i in range(0,len(names),600):
            block=names[i:i+600]
            key=str(i).zfill(5)
            sub=OUT/key
            guard(OUT,5<<30)
            if not sub.exists():
                with TemporaryDirectory(dir=OUT) as tmp:
                    result=compare(db,Path(tmp),block,docs,new)
                    save_new(Path(tmp)/'核验.json',dict(binding=mark,**result,eligible=False))
                    Path(tmp).rename(sub)
            f=sub/'核验.json';r=read(f)
            check(r['binding']==mark and block==r['names'] and r['sha256']==sha(sub/'名称.parquet'),'分片')
            parts[key]=sha(f)
            paths.append(str(sub/'名称.parquet'))
            print(key,r['n'],flush=True)
        q=db.execute
        stats=q("""select count(*),count(distinct (accession_number,ordinal)),count(distinct accession_number),
           countif(issuer=''),countif(figi<>''),count(distinct issuer) from read_parquet(?)""",[paths]).fetchone()
        check(stats[:3]==(3708538,3708538,9037),'完整范围')
        print(REPORT,save_new(REPORT,dict(parts=parts,stats=list(stats),binding=mark,eligible=False)),stats)
if __name__=='__main__':
    with external_output_lock(M/'机构申报名称回读.lock'):run()
