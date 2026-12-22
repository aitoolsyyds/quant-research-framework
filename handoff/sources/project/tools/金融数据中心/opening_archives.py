"""Recover the full first observation of every symbol across the original quote archives."""
import csv, zipfile
from pathlib import Path
from center import guard,sha,check,read,external_output_lock,M,V
from evidence import save_new,acquisition
from governance import WORK,PLAN,RULE,SNAP
from symbol_sources import archives
from vintage_restore import OUT as H
from asof_evidence import archives as verified
from event_history_check import POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'报价首日版本'/sha(SCRIPT)[:16]
TABLES=('stocks','funds','daily')
POLICY=dict(BASE,目标='独立从全部已登记新旧 ZIP 回查每个代码首次观测、末次观测、数量及首行，核转板与上市边界。',
    范围='股票、其他产品、日基本面全部原件含重复摘要归档。按实际内容去重扫描。各版时刻独立。',
    输入='固定下载清单、归档恢复清单、各版 ZIP 和字段。',
    输出='逐包实际行数和逐码首末界、首行与原始资料行号。存档不明时刻不补填。',
    判断规则='按每份原 ZIP 的代码与日期比较，首日分别取最小日期，首条证据不代表首次上市或实际公开时间。',
    核验依据='核每个原始路径及校验值、字段顺序、全表数量、CRC，并和另一套 SQL 归档还原逐码核对。',
    独立验收='用固定分区、旧版差集还原及独立分组聚合验证首末日、行数、首行字段值及应有行缺口。',
    完成条件='逐版本覆盖所有存档，回查通过后只用于边界诊断，正式资格另核。')
def frozen():
    data={}
    for t in TABLES:
        refs=archives(t)
        available=verified(t)
        for z in refs.values():
            check(sha(Path(z['path']))==z['digest'],'原件变化 '+t)
        check(set(available)=={r['digest'] for r in refs.values()},'历史版本缺失')
        data[t]=refs
    return data
def scan(t,ref,cols,expected):
    source=Path(ref['path'])
    found={}
    with zipfile.ZipFile(source) as z:
        member,=z.namelist()
        with z.open(member) as stream:
            check(stream.readline().decode('utf-8-sig').strip().split(',')==cols and cols[:2]==['ticker','date'],'表头')
            for i,line in enumerate(stream,1):
                if b'"' in line:
                    row,=csv.reader([line.decode('utf8')],strict=True)
                    check(len(row)==len(cols),'宽度')
                    key,day=map(str.encode,row[:2])
                else:
                    key,day,_=line.split(b',',2)
                if i%5000000==0:guard(OUT,2<<30)
                if key not in found:
                    found[key]=[1,day,day,i,line]
                    continue
                rec=found[key]
                rec[0]+=1
                if day<rec[1]:rec[1],rec[3],rec[4]=day,i,line
                elif day>rec[2]:rec[2]=day
    check(i==expected and sha(source)==ref['digest'],'行数或原件漂移')
    result={}
    for key,(cnt,lo,hi,n,line) in sorted(found.items()):
        row,=csv.reader([line.decode('utf8')],strict=True)
        check(len(row)==len(cols) and [key.decode(),lo.decode()]==row[:2] and hi>=lo,'首日行')
        result[key.decode()]=[cnt,lo.decode(),hi.decode(),n,row[2:]]
    return result
def run():
    guard(OUT,3<<30)
    proof=acquisition()['tables']
    refs=frozen()
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=dict(program=sha(SCRIPT),snapshot=V,rule=RULE,plan=sha(PLAN),archive=sha(H/'全表还原.json'),
             inputs=refs,policy=POLICY,schemas={t:read(SNAP)[t]['fields'] for t in TABLES})
    key=save_new(OUT/'范围.json',cfg)
    results={}
    for t,versions in refs.items():
        for name in sorted(versions):
            ref=versions[name]
            h=ref['digest']
            if h in results:continue
            f=OUT/(t+'-'+h+'.json')
            expected=proof[t]['rows'] if h==proof[t]['sha256'] else read(H/t/h/'还原.json')['archived']
            if not f.exists():
                data=scan(t,ref,cfg['schemas'][t],expected)
                save_new(f,dict(binding=key,table=t,version=h,rows=expected,symbols=data,eligible=False))
            item=read(f)
            check(item['binding']==key and item['version']==h and item['table']==t and
                 sum(r[0] for r in item['symbols'].values())==item['rows']==expected,'复读')
            results[h]=dict(table=t,file=f.name,sha256=sha(f),rows=expected,symbols=len(item['symbols']))
            print(t,h[:8],expected,results[h]['symbols'],flush=True)
    check(sha(SCRIPT)==cfg['program'],'程序更新')
    print(OUT,save_new(OUT/'首日原件.json',dict(binding=key,versions=results,eligible=False)))
if __name__=='__main__':
    with external_output_lock(M/'首日版本核对.lock'):run()
