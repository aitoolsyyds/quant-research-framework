"""Independent 03 replay from the four raw symbol directories. No date backfill."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter,defaultdict
from html.parser import HTMLParser
from urllib.parse import unquote,urlsplit
import csv

from center import M,check,guard,read,write,sha,external_output_lock
from directory_roll_v32 import EXERCISE,PUBLIC,directory
from trial_v32 import task_check,bind,csvfile,record
from trial_risk_v32 import frame
from verify_trial_v32 import rows
from exchange_status_v32 import OUT as BASE,REPORT as SOURCE,classify
from nasdaq_status_check import Grid

CODE = Path(__file__).resolve()
OUT = BASE/('目录原件复验-'+sha(CODE)[:12])
REPORT = OUT/'独立回读.json'


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.files = []

    def handle_starttag(self,tag,attrs):
        if tag=='a':
            url = urlsplit(dict(attrs)['href'])
            check(url.scheme in ('','file'),'unexpected address')
            p = BASE/unquote(url.path)
            check(p.is_file(),'link')
            if url.scheme:self.files.append(p.name)


def examples():
    event = ('2026-02-03','Financial Status Changes','A - Common Stock','N-Normal','D-Deficient','A',1)
    same = list(event)
    same[4] = 'N-Normal'
    name = event[2]
    check(classify([event],'2026-02-02','N',name)[0] is None,'future')
    check(classify([event,tuple(same)],event[0],'D',name)[1]=='同日多条待核','tie')
    check(classify([event],event[0],'D','B')[1]=='名称或类别需另核','identity')
    check(classify([event],event[0],'N',name)[1]=='同代码状态差异待核','mismatch')
    for action in ['Issue Suspensions','Security Additions','Issue Deletions']:
        br = ('2026-02-04',action,name,'','','A',2)
        check('不沿用' in classify([br,event],br[0],'D',name)[1],'separate intervals')
    return 7


def run():
    task_check()
    guard(OUT,2<<30)
    pins = {}
    bind(SOURCE,'b23baef18cce0aa41736a41d95b803c03d09255132749fad2e7e35dbd43a386e',pins)
    proof = read(SOURCE)
    check(not proof['formal'] and not proof['returns_read'] and proof['grade']=='C','isolation')
    for p,v in proof['files'].items():bind(BASE/p,v,pins)
    for p,v in proof['inputs'].items():bind(Path(p),v,pins)
    bind(PUBLIC,'b71eaad09f36ca794ad1b174be7df0591a0c87ec9f6a86b58b07e5bd4a5169ca',pins)
    pub = read(PUBLIC)
    receipt = EXERCISE/'RECEIPT.json'
    bind(receipt,'c4442a6ebfa4aa12cb3e9505ff15afb185c3b1511d521d1b6ff2f48826b543f2',pins)
    meta = read(receipt)
    middle, = [r for r in meta['files'] if r['file']=='nasdaqlisted.txt']
    frames = [frame(line,pins) for line in ('long','short')]
    sources = []
    for _,doc,files,_ in frames:
        p = files['nasdaqlisted.txt']
        sources.append((p,doc['pins'][str(p)],doc['received']['directory']))
    sources[1:1] = [(PUBLIC.parent/pub['snapshot'],pub['sha256'],pub['received_utc']),
                     (EXERCISE/middle['file'],middle['sha256'],middle['received_at_utc'])]
    dirs,dates = [],[]
    for path,digest,arrival in sources:
        bind(path,digest,pins)
        _,created = directory(path,arrival)
        dates.append(created[:10])
        with path.open(encoding='utf-8-sig') as f:
            raw = list(csv.DictReader(f,delimiter='|'))
            dirs.append({r['Symbol']:r for r in raw[:-1]})
    check(dates==['2026-11-27','2026-12-09','2026-12-11','2026-12-15'],'directory dates')
    events = defaultdict(list)
    for p in proof['pages'].values():
        page = Path(p['path'])
        check(sha(page)==p['sha256'] and sha(page.with_suffix('.json'))==p['receipt'],'page binding')
        g = Grid()
        g.feed(page.read_text(encoding='utf-8-sig'))
        for j,r in enumerate(g.data[1:],1):
            events[r[1]].append((r[0],r[3],r[5],r[6],page.name,j))
    expected = {}
    for idx,(_,doc,_,pool) in zip((0,3),frames):
        for t,item in pool.items():
            raw = dirs[idx][t]
            check(raw['Security Name']==item['directory_name'],'name')
            expected[doc['signal'],item['security_id']] = (t,raw['Financial Status'],doc['directory'])
    data = rows(BASE/'全池状态.csv')
    lines = [['信号日','永久ID','代码',*dates,'此前生效日','此前状态','当日记录','判读','原件','页内行']]
    counts = Counter()
    for r in data:
        day,t,s = r['信号日'],r['代码'],r['状态']
        check(expected.pop((day,r['永久ID']))==(t,s,r['目录时间']),'raw directory')
        cutoff = r['目录时间'][:10]
        changes = [e for e in events[t] if cutoff<e[0]<=day]
        check(bool(changes)==bool(r['目录至信号日变动']),'date cut')
        mismatch = r['核对结果']=='同代码状态差异待核'
        if not (mismatch or changes):continue
        check(not r['前20席位'],'top conflict')
        transition = [d.get(t,{}).get('Financial Status','缺代码') for d in dirs]
        if changes:
            e, = changes
            if e[1]=='Financial Status Changes':
                check(e[3].split('-')[0]==s and e[0]==day,'later alignment')
                verdict = '目录值与信号日生效值相同，生效前不沿用'
            else:
                check(e[1]=='Name/Symbol Changes','event kind')
                verdict = '名称或代码变动另核'
        else:
            check(mismatch and day==dates[-1] and transition[-2]!=transition[-1],'unresolved change')
            e, = [v for v in events[t] if v[4]==r['原件'] and v[5]==int(r['页内行'])]
            check(e[3].split('-')[0]==transition[-2] and e[3].split('-')[0]!=s,'intermediate state')
            verdict = '末两份目录有变化，缺对应生效依据'
        counts[verdict]+=1
        lines.append([day,r['永久ID'],t,*transition,r['变动日'],r['新状态'],e[1] if changes else '',verdict,e[4],e[5]])
    check(not expected and len(data)==5283 and sorted(counts.values())==[5,5,10],'census')
    top = rows(BASE/'前20状态.csv')
    changed = rows(BASE/'后续变动.csv')
    html = Links()
    html.feed((BASE/'状态变动.html').read_text())
    check(html.files==[r['原件'] for r in top if r['状态']!='N']+[r['原件'] for r in changed],'page links')
    for r in changed:
        check([d[r['代码']]['Financial Status'] for d in dirs]==list('DNNN'),'follow-up')
    codx = [(e[0],e[1]) for e in events['CODX']]
    check(('2026-01-14','Issue Suspensions') in codx and ('2026-03-11','Security Additions') in codx,'CODX')
    with TemporaryDirectory(dir=BASE) as td:
        tmp = Path(td)/'replay'
        tmp.mkdir()
        name = '四期目录与日期差异.csv'
        csvfile(tmp/name,lines)
        proof2 = dict(grade='C',formal=False,returns_read=False,code=sha(CODE),inputs=pins,raw_keys=len(data),
                      examples=examples(),top_links=len(html.files),dates=dates,counts=dict(counts),files={name:sha(tmp/name)},
                      scope='仅逐键对回目录与窗口内变动。中间日期按同代码比较，不假定连续。变动记录晚到，不更改原榜。')
        write(tmp/REPORT.name,proof2)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof2 and sha(OUT/name)==proof2['files'][name],'proof')
        record('03',REPORT)
        print(REPORT,sha(REPORT),counts)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()
