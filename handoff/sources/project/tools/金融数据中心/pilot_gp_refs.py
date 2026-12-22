"""Single-pass extraction of GP clock and source references. Never copy amounts, ratios or subsequent returns."""
import json,gzip,hashlib,os
from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory
from research_clock_bridge import M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,H,VERSION,REPORT as BR,DEST as C,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
REPORT=OUT/'旧试点引用清单.json'
POLICY=dict(BASE,目标='按原试点月度收件凭据提取输入引用、通知和状态，避免重复扫描原始文件。全程不读取收益及排名。',
 范围='全部58个原样本月，每月400只。试点的决定日保留原始时钟。',
 输入='冻结开发和留出索引、原始财报归档、两套时间状态对照，不含策略结果。',
 判断规则='按原压缩字节摘要、行号、实际时点和证券逐条核对，保留原生报告和字段、版本序号及通知位置。无引用不推定无报告。',
 输出='输入位置、通知及报告状态，按月冻结。无原始金额和指标值。',
 业务边界='事后证据。仅用于排查原有程序差异，不是新信号或机构许可。引用相同不证明可用。',
 独立验收='与原试点样本CSV和全部模型键对照，逐月重核归档摘要与原行，通知、字段、时点另行检查。',
 失败恢复='单月校验成功才提交。中断时复验已有月份的原始摘要及输出再续作。')
class Tap:
    def __init__(self,f):
        self.f=f;self.digest=hashlib.sha256()
    def read(self,n=-1):
        b=self.f.read(n);self.digest.update(b);return b
def source():
    refs={BR:'b40fd3b297284048d69bee0d85ffeefb0140eca74cae2e12ca288ddc1a0ac9cf',
        H/'development.json':'806750505109a9b20b99abccaf909f378e5ccbd92b30833133e6a26d359cbe01',
        H/'holdout.json':'7a35ea4415086c0b11c3496173a39a642864799d642c4ccbc7e295fa09f76577'}
    p=C/'时钟隔离.parquet';refs[p]=read(BR)['files'][p.name]
    check(all(sha(k)==h for k,h in refs.items()),'试点证据')
    files={};keys={}
    for cohort in ['development','holdout']:
        for loc,digest in read(H/(cohort+'.json'))['archives'].items():
            f=Path(loc)
            if not f.parent.name.startswith('fiscal-162-complete-'):continue
            month=f.parent.name[-6:];guard(f)
            check(f.name in ('raw.jsonl','raw.jsonl.gz') and month not in files and
                f.resolve().is_relative_to(M.parent.parent) and f.is_file(),'归档位置')
            files[month]=(f,digest,cohort);keys[month]={}
    with connect() as db:
        for sid,d,c,g,r,cohort in db.execute("""select security_id,d,pilot_utc,gp_state,gp_reason,cohort
            from read_parquet(?)""",[str(p)]).fetchall():
            m=d[:7].replace('-','')
            check(files[m][2]==cohort and sid not in keys[m],'键')
            keys[m][sid]=(d,c,g,r)
    check(len(files)==58 and all(len(k)==400 for k in keys.values()),'样本')
    return {str(k):h for k,h in refs.items()},files,keys
def project(r,number,expect):
    sid=r['security_id'];d,c,g,reason=expect[sid]
    check((r['signal_available_at'],r['state'],r['reason'])==(c,g,reason),'历史状态')
    deps=[]
    for u in r['used']:
        s=u['source_ref']
        versions=[[v['parquet_physical_ordinal'],v['filing_day']] for v in s.get('used_versions',[])]
        deps.append([u['dimension'],u['reportperiod'],u.get('field'),s.get('selection_reason'),
            s.get('cell_state'),s.get('notice_locators',[]),versions,s.get('version_ordinals',[])])
    return [sid,d,number,c,g,reason,r['details'].get('required_branches'),deps]
def scan(key):
    m,(f,digest,cohort),expected=key
    dest=OUT/m;receipt=dest/'引用回执.json';data=dest/'引用.json'
    guard(dest,4<<30)
    if not dest.exists():
        found={}
        with f.open('rb',buffering=4<<20) as raw:
            tap=Tap(raw)
            stream=gzip.GzipFile(fileobj=tap,mode='rb') if f.suffix=='.gz' else tap
            tail=b'';n=0
            while b:=stream.read(4<<20):
                lines=(tail+b).split(b'\n');tail=lines.pop()
                for line in lines:
                    n+=1
                    if b'"JKP153:gp_at"' not in line:continue
                    r=json.loads(line)
                    if r['source_id']=='JKP153:gp_at' and r['component_id'] in ('raw','raw_exact'):
                        sid=r['security_id'];check(sid not in found,'重复')
                        found[sid]=project(r,n,expected)
            if tail.strip():
                n+=1;r=json.loads(tail)
                if r['source_id']=='JKP153:gp_at' and r['component_id'] in ('raw','raw_exact'):
                    sid=r['security_id'];check(sid not in found,'末行重复')
                    found[sid]=project(r,n,expected)
            check(set(found)==set(expected) and tap.digest.hexdigest()==digest,'原压缩字节或漏行')
        with TemporaryDirectory(dir=OUT) as t:
            tmp=Path(t)
            h=save_new(tmp/data.name,[found[k] for k in sorted(found)])
            save_new(tmp/receipt.name,dict(month=m,cohort=cohort,archive=str(f),digest=digest,lines=n,
                 output=h,program=sha(SCRIPT),eligible=False,applied=0))
            tmp.rename(dest)
    else:check(sha(f)==digest,'旧归档变化')
    doc=read(receipt)
    check(doc['digest']==digest and doc['program']==sha(SCRIPT) and doc['month']==m and doc['archive']==str(f)
       and sha(data)==doc['output'] and len(read(data))==400,'回读')
    return m,sha(receipt)
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    refs,files,keys=source()
    inputs=[(m,files[m],keys[m]) for m in sorted(files)]
    with ThreadPoolExecutor(max_workers=3) as pool:
        parts={}
        for m,h in pool.map(scan,inputs):
            parts[m]=h
            if len(parts)%10==0:print('完成月份',len(parts),flush=True)
    doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,source=refs,policy=POLICY,program=sha(SCRIPT),
        columns=['security_id','d','raw_line','pilot_cutoff','state','reason','required','dependencies'],
        dependency=['dimension','reportperiod','field','selection_reason','cell_state','notices','versions','membership'],
        parts=parts,archives_bytes=sum(x[0].stat().st_size for x in files.values()),eligible=False,applied=0)
    print(REPORT,save_new(REPORT,doc),len(parts))
    check(read(REPORT)==doc,'总表')
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
