"""Independent verification of annual file positions and the SEC 2023 XML field displacement."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter,defaultdict
import hashlib,csv,io,re
from xml.etree import ElementTree as ET
from center import M,V,guard,check,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from fund_series_index import OUT as IDX,RECORD,RAW,YEARS,inputs,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'基金份额字段复核'/sha(SCRIPT)[:16]/IDX.parent.name
FINAL=OUT/'逐年证据'
PROOF=FINAL/'独立读回.json'
NORMAL=('reporting_file_number','cik','entity_name','entity_org_type','series_id','series_name','class_id','class_name','class_ticker')
SHIFT=('reporting_file_number','cik','entity_org_type','series_id','series_name','class_id','class_name','class_ticker','address_1')
POLICY=dict(BASE,目标='逐行重读年度 CSV 和 XML。检查原生报表能否以错列解释及恢复九个身份字段。',
 输入='两种格式原件、原始列名、类股及系列编号和首轮保留的错误行。',
 判断规则='2023 年 XML 缺少 entity_name 标签。仅当整年符合固定标签位置、重建九列与同年另一文件逐项相符、编号唯一且反向覆盖全部行时，另存映射。其余年份不得套用。',
 业务边界='仅恢复目录字段对应，不授予历史证券身份或计算资格。不猜改其他年份、公司名称及地址。',
 输出='按年度反查第一版全部行。保留 2023 年 XML 原件与只读新解释、对侧行号及内容摘要。其余差异单列。')
def config():
    check(sha(RECORD)=='c69e93b3cc60b9ea7c7cb7c78a0505eae9f5348cbc1ad620335497fa83b46898'
        and read(RECORD)['source']==sha(IDX/'来源.json') and inputs()==read(IDX/'来源.json'),'来源')
    for yr,h in read(RECORD)['years'].items():
        f=IDX/yr/'核对.json'
        check(sha(f)==h and sha(f.parent/'原序.parquet')==read(f)['sha256'],'索引 '+yr)
    return dict(script=sha(SCRIPT),source=sha(RECORD),plan=sha(PLAN),version=RULE,snapshot=V,
           standard=list(NORMAL),displaced=list(SHIFT),policy=POLICY,eligible=False)
def loadfiles(y):
    source=RAW/(y+'.csv')
    skip=[];first={};second={};fixed={}
    raw=source.read_bytes().decode('utf-8-sig')
    for i,line in enumerate(csv.reader(io.StringIO(raw,newline=''),strict=True),1):
        if not line[1].strip().isdecimal():
            skip.append(i)
            continue
        a=tuple(s.strip() for s in line[:9])
        first[i]=(a[:1]+(a[1].zfill(10),)+a[2:],any(line[14:]))
    xml=RAW/(y+'.xml')
    check(xml.read_bytes().count(b'<company>')==read(IDX/y/'核对.json')['counts']['XML'],'原始 XML 行数')
    for _,node in ET.iterparse(xml,events=('end',)):
        if node.tag!='company':continue
        d={c.tag:(c.text or '').strip() for c in node}
        d['cik']=d['cik'].zfill(10)
        n=len(second)+1
        second[n]=(tuple(d.get(k,'') for k in NORMAL),False)
        if y=='2023':
            check('entity_name' not in d and all(k in d for k in SHIFT),'标签不一致')
            fixed[n]=tuple(d[k] for k in SHIFT)
        node.clear()
    check(skip==[r[0] for r in read(IDX/y/'核对.json')['ignored']],'非数据行')
    return {'CSV':first,'XML':second},fixed
def idstatus(t,extra):
    if extra:return 'EXTRA_COLUMN'
    if not (len(t[1])==10 and t[1].isdecimal() and int(t[1])):return 'CIK'
    if not (t[4].startswith('S') and len(t[4])==10 and t[4][1:].isdecimal()):return 'SERIES'
    if not (t[6].startswith('C') and len(t[6])==10 and t[6][1:].isdecimal()):return 'CLASS'
    code=t[8]
    if code.upper() in {'NULL','[NULL]','N/A','NONE','NOT APPLICABLE',''}:return 'NO_SYMBOL'
    if code.isascii() and code[:1].isalpha() and code==code.upper() and code.isalnum() and len(code)<=10:return 'IDENTIFIER'
    return 'REVIEW_SYMBOL'
def one(db,y,out):
    sides,fixed=loadfiles(y)
    by={}
    for fmt,data in sides.items():
        back=defaultdict(list)
        for pos,(t,_) in data.items():back[t[6]].append(pos)
        by[fmt]=back
    recorded={(m,i):r for m,i,*r in db.execute('select * from read_parquet(?)',[str(IDX/y/'原序.parquet')]).fetchall()}
    stats=Counter()
    for fmt,alt in [('CSV','XML'),('XML','CSV')]:
        for i,(t,extra) in sides[fmt].items():
            _,cik,_,_,series,_,cl,_,symbol=t
            status=idstatus(t,extra)
            linked=None
            if len(by[fmt][cl])==len(by[alt][cl])==1:linked=by[alt][cl][0]
            if status in ('EXTRA_COLUMN','CIK','SERIES','CLASS'):label='INVALID_ID'
            elif len(by[fmt][cl])>1:label='DUPLICATE'
            elif not linked:label='NO_UNIQUE_PEER'
            else:
                other,oextra=sides[alt][linked]
                if any(other[j]!=t[j] for j in (1,4,6,8)) or oextra:label='CONFLICT'
                elif other!=t:label='NAME_OR_ORG'
                else:label='SAME'
            check(recorded.pop((fmt,i))==[cik,series,cl,symbol,status,label,linked],'索引不符 '+str((y,fmt,i)))
            stats[fmt]+=1
            if fmt=='CSV' and label=='CONFLICT' and symbol.isdecimal() and other[8].isdecimal() and int(symbol)==int(other[8]):
                stats['numeric_format']+=1
            if fmt=='CSV' and label=='NO_UNIQUE_PEER':
                stats['unpaired']+=1
                if y=='2025':check(24900<=i<=40823,'超出尾段')
    check(not recorded,'索引额外行')
    if y=='2023':
        check(len(fixed)==len(sides['CSV'])==len(sides['XML'])==40692,'2023 分母')
        unmatched=set(sides['CSV'])
        with (out/'映射.csv').open('x',newline='') as f:
            writer=csv.writer(f)
            writer.writerow(['xml_row','csv_row','record_digest'])
            for n,t in fixed.items():
                check(idstatus(t,False) in ('IDENTIFIER','NO_SYMBOL','REVIEW_SYMBOL'),'修复结构')
                j,=by['CSV'][t[6]]
                check(sides['CSV'][j]==(t,False) and sides['XML'][n][0]!=t and j in unmatched,'错列反验')
                unmatched.remove(j)
                writer.writerow([n,j,hashlib.sha256(repr(t).encode()).hexdigest()])
                stats['recovered_layout']+=1
        check(not unmatched,'缺口')
    return dict(stats)
def run():
    guard(OUT,3<<30)
    cfg=config()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'规则.json',cfg)
    if not FINAL.exists():
        with TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            folder=Path(tmp);allstats={}
            for y in YEARS:
                allstats[y]=one(db,y,folder)
                print(y,allstats[y],flush=True)
            file=folder/'映射.csv'
            check(db.execute('select count(*),count(distinct xml_row),count(distinct csv_row),count(distinct record_digest) from read_csv(?)',
                    [str(file)]).fetchall()==[(40692,40692,40692,40692)],'索引唯一')
            save_new(folder/PROOF.name,dict(binding=mark,stats=allstats,layout=sha(file),eligible=False,holdings_rewritten=0))
            folder.rename(FINAL)
    check(read(PROOF)['binding']==mark and read(PROOF)['layout']==sha(FINAL/'映射.csv'),'核验')
    print(PROOF,sha(PROOF))
if __name__=='__main__':
    with external_output_lock(M/'基金份额原件复核.lock'):run()
