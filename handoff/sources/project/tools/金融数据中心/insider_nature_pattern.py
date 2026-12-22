"""Q17. Identify affected ownership descriptions by filing. Never realign by row number."""
import csv,io,zipfile
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,check,sha,read,guard,external_output_lock
from governance import PLAN,WORK,RULE
from insider_sources import ROOT as ZIP
from insider_price_context import REPORT,LEDGER,INDEX
from insider_price_raw_audit import PROOF
from insider_column_replay import DEST as MORE,PROOF as MP
from insider_nature_queue import QUEUE as CANDIDATES,BIND
from evidence import save_new
from normalize import connect
SCRIPT=Path(__file__)
ROOT=WORK/'内部人持有性质与顺序'/sha(SCRIPT)[:16]
RESULT=ROOT/'覆盖.json'
TABLES=('DERIV_TRANS','NONDERIV_TRANS')

def scan(z,t):
    name,=[n for n in z.namelist() if Path(n).name.upper()==t+'.TSV']
    groups=defaultdict(list)
    with z.open(name) as f:
        reader=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),delimiter='\t',strict=True)
        fields=next(reader)
        i=fields.index('DIRECT_INDIRECT_OWNERSHIP');j=fields.index('NATURE_OF_OWNERSHIP')
        check(fields[:2]==['ACCESSION_NUMBER',t+'_SK'],'原始交易键')
        for row in reader:
            if not row:continue
            if len(row)!=len(fields):raise ValueError('宽度')
            groups[row[0]].append((int(row[1]),row[i],row[j]!=''))
    flags={}
    for acc,rows in groups.items():
        rows.sort()
        direct=sum(k=='D' and x for _,k,x in rows)
        indirect=sum(k=='I' and not x for _,k,x in rows)
        other=sum(k not in ('D','I') for _,k,x in rows)
        blank=sum(not x for _,_,x in rows)
        prefix=0<blank<len(rows) and all(v[2] for v in rows[:-blank])
        flags[acc]=(len(rows),direct,indirect,other,prefix)
    return flags

def part(db,q,t,z):
    key=t+'_SK'
    a=INDEX/q/'manifest.json';m=MORE/q/'核对.json'
    check(sha(a)==read(LEDGER)['quarters'][q] and sha(m)==read(MP)['parts'][q],'季度版本')
    for f,h,label in [(INDEX/q/(t+'.parquet'),read(a)['tables'][t]['sha256'],'idx'),
                 (MORE/q/(t+'.parquet'),read(m)['details'][t]['sha256'],'extra')]:
        check(sha(f)==h,'索引摘要')
        db.read_parquet(str(f)).create_view(label,replace=True)
    db.execute(f"""create or replace temp table x as select accession_number acc,{key} sk,cast({key} as bigint) n,
        direct_indirect_ownership side0,nature_of_ownership descr from idx join extra using(accession_number,{key})""")
    expected=read(m)['details'][t]['rows']
    check(db.sql('select count(*),count(distinct(acc,n)) from x').fetchall()==[(expected,expected)],'键覆盖')
    actual={r[0]:tuple(r[1:]) for r in db.sql("""select acc,count(*),countif(side0='D' and descr<>''),
          countif(side0='I' and descr=''),countif(side0 not in ('D','I')),
          coalesce(max(n) filter(descr<>'')<min(n) filter(descr=''),false) from x group by acc""").fetchall()}
    check(actual==scan(z,t),'独立全组核对')
    items=[];counts=Counter()
    for acc,(n,dc,ic,other,prefix) in sorted(actual.items()):
        risk='NO_CONTRAST'
        if other:risk='OTHER_SIDE'
        elif dc or ic:risk='PAIRED_PREFIX' if dc==ic and prefix else 'OTHER_CONTRAST'
        elif prefix:risk='PREFIX_ONLY'
        counts[risk+'_rows']+=n;counts[risk+'_groups']+=1
        counts['direct_with_description']+=dc;counts['indirect_empty']+=ic
        if dc or ic or other:items.append([acc,n,dc,ic,other,prefix])
    previous=[]
    for acc,sk,inspect,same in db.execute("""select c.acc,c.sk,c.inspect_xml,x.descr=c.nature and x.side0=c.directness
          from candidates c left join x using(acc,sk) where c.q=? and c.branch=? order by 1,2""",[q,t]).fetchall():
        check(same,'回查候选')
        previous.append([acc,sk,inspect,*actual[acc]])
    samples=[]
    if t=='DERIV_TRANS':
        for acc,v in read(PROOF)['docs'].items():
            if v['quarter']==q:samples.append([acc,v['nature_status'],*actual[acc]])
    return dict(rows=expected,groups=len(actual),counts=dict(counts),flagged=items,candidates=previous,samples=samples)

def run():
    guard(ROOT,4<<30)
    check(sha(PROOF)=='6c78034ad1512db6f2b8f45cfe46aeb03347afd221052d3bd39fbbda654da5e8'
      and sha(MP)=='837630948c4321e2f67a39118d289b7aa257e9717c01c90513d2015d9c598ec2'
      and sha(LEDGER)=='818a8e3300a8b525cb7293e337cb35045f4342a54e465f169840784b6d371a27'
      and sha(REPORT)=='ed0acef87da09c46e2b1f509cedebd3eac3d3d1ffa5cf45e88dc4292ee3ee3e4'
      and sha(CANDIDATES)==read(BIND)['queue']=='5d283de9ba562be245dc130414d0b5ab14e3c66365c3580839cb09a3f9c9bee8','输入')
    ROOT.mkdir(parents=True,exist_ok=True)
    archives=read(REPORT)['archives'];check(archives.keys()==read(MP)['parts'].keys(),'季度集合')
    parts={};totals=Counter();candidates=Counter();sample=Counter();all_keys=set()
    with connect() as db:
        db.read_parquet(str(CANDIDATES)).create_view('candidates')
        for q,digest in sorted(archives.items()):
            guard(ROOT,4<<30);p=ZIP/(q+'.zip');dest=ROOT/(q+'.json')
            check(sha(p)==digest,'原始季度')
            binding=dict(q=q,source=digest,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,
                      sample=sha(PROOF),candidates=sha(CANDIDATES),prior=sha(MP),index=sha(LEDGER))
            if not dest.exists():
                with zipfile.ZipFile(p) as z:tables={t:part(db,q,t,z) for t in TABLES}
                save_new(dest,dict(binding=binding,tables=tables,eligible=False,applied=0))
            d=read(dest);check(d['binding']==binding and not d['eligible'] and not d['applied'],'断点')
            parts[q]=sha(dest)
            for t in TABLES:
                r=d['tables'][t];totals.update(r['counts']);totals.update(rows=r['rows'],groups=r['groups'])
                for acc,sk,inspect,n,dc,ic,other,prefix in r['candidates']:
                    all_keys.add((q,t,acc,sk));candidates['all']+=1
                    if dc or ic or other:
                        candidates['contrast']+=1;candidates['contrast_inspected']+=int(inspect)
                for acc,status,n,dc,ic,other,prefix in r['samples']:
                    sample[status+('_contrast' if dc or ic or other else '_unflagged')]+=1
            if len(parts)%10==0:print(len(parts),totals['rows'],flush=True)
    check(len(parts)==83 and totals['rows']==read(MP)['totals']['rows']==10111543 and
         len(all_keys)==candidates['all']==8487 and sum(sample.values())==131,'全期覆盖')
    summary=dict(totals=dict(totals),prior_candidates=dict(candidates),sample=dict(sample))
    print(save_new(RESULT,dict(summary=summary,parts=parts,program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,
        limits=['按申报及表分组。D 带描述或 I 描述空仅标为复核线索。不能反推无信号行正确。',
                '前缀按 SEC 数值键排序，只用于形态诊断。不得依次填入间接持有行或更改持有人身份。',
                '样本有目的选取，不估计全库错误率。候选保留原状态，不发布。'],eligible=False,applied=0)),summary)
if __name__=='__main__':
    with external_output_lock(M/'持有说明顺序.lock'):run()
