"""Check locked 07T risk outputs independently against the project's TA-Lib reference."""
import csv, gzip, importlib.util
from pathlib import Path
from html.parser import HTMLParser
from center import check, sha, read, write, M, external_output_lock
from normalize import connect
from trial_v32 import TARGET, task_check, record
from verify_trial_v32 import rows

ROOT=TARGET/'波动风险-e96c5570b941'
LIB=Path('因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_OHLCV与递归组件_v3')
REF={'native.py':'7fc7796b717bcb2bfb34655b139af0b62f4bf988d4c0a1acfe68476e674691d9',
     'contract.json':'31565a7b47953dbcc2cae38df79a38f5e206f219b26e66e72baba5f336193f16',
     'source_reference.dylib':'dcfd617392d9524bd95cf7d5625217e79b1eacc49811c1a630d02dc3cdb551fd'}

class Page(HTMLParser):
    def __init__(self):
        super().__init__()
        self.data={}
        self.cell=False
        self.links=[]
    def handle_starttag(self,tag,attrs):
        if tag=='section':
            self.key=dict(attrs)['id']
            self.data[self.key]=[]
        if tag=='a':self.links.append(dict(attrs)['href'])
        if tag=='td':
            self.cell=True
            self.data[self.key].append('')
    def handle_data(self,text):
        if self.cell:self.data[self.key][-1]+=text
    def handle_endtag(self,tag):
        if tag=='td':self.cell=False

def verify():
    task_check()
    p=ROOT/'风险核对.json'
    check(sha(p)=='6fc2bf4b09ef7a49cc96e346f8a30566fb7806ab9af2cb91f54852029fef1313','risk pin')
    info=read(p)
    check(all(sha(ROOT/k)==v for k,v in info['files'].items()),'files')
    check(all(sha(Path(k))==v for k,v in info['inputs'].items()),'sources')
    check(all(sha(LIB/k)==v for k,v in REF.items()),'native library')
    spec=importlib.util.spec_from_file_location('natr_reference',LIB/'native.py')
    native=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(native)
    page=Page()
    page.feed((ROOT/'长短线研究试排与风险.html').read_text())
    check(len(page.data)==5 and len(page.links)==16 and all(
        a[1:] in page.data if a.startswith('#') else
        (ROOT/a).is_file() and (ROOT/a).resolve().is_relative_to(TARGET) for a in page.links),'links')
    calendar,=[Path(k) for k in info['inputs'] if k.endswith('.csv.gz') and 'schedule' in k]
    report={}
    for line,day in [('long','2026-11-27'),('short','2026-12-15')]:
        csv_rows=rows(ROOT/(line+'.csv'))
        risk={r['永久ID']:r for r in csv_rows}
        valid={r['代码']:float(r['快照NATR14%']) for r in csv_rows if r['快照NATR14%']}
        check(len(risk)==len(csv_rows)==info['summary'][line]['pool'] and
              len(valid)==info['summary'][line]['replayed'],'coverage')
        check(all(r['风险观察日']==day and bool(r['快照NATR14%'])==(r['状态或缺口']=='快照复算')
                  and r['状态或缺口'] for r in csv_rows),'missing')
        with gzip.open(calendar,'rt') as f:
            axis=[r['session_date'] for r in csv.DictReader(f) if '2018-01-02'<=r['session_date']<=day]
        m,=[Path(k) for k in info['inputs'] if k.endswith('/manifest.json') and '-'+line+'-' in k]
        data=read(m)
        tail={}
        if line=='short':
            for dt in axis[-11:]:
                src,=[Path(k) for k in data['pins'] if k.endswith('/'+dt+'.csv')]
                for r in rows(src):
                    if r['ticker'] in valid:
                        key=(r['ticker'],r['date'])
                        check(key not in tail,'duplicate')
                        tail[key]=[float(r[k]) for k in ('high','low','close')]
            paths=[k for k in info['inputs'] if '/02_标准化数据/stocks/' in k and k.endswith('.parquet')]
        else:paths=[k for k in data['pins'] if k.endswith('/stocks.parquet')]
        last='2026-11-30' if tail else day
        expected=axis[:-11] if tail else axis
        diffs=[]
        with connect() as db:
            q=db.execute("""select ticker,list(date order by date),list(high::double order by date),
                 list(low::double order by date),list(close::double order by date)
                 from read_parquet(?) where date between '2018-01-02' and ? and ticker in
                 (select unnest(?)) group by ticker""",[paths,last,sorted(valid)])
            while row:=q.fetchone():
                t,dates,*cols=row
                check(dates==expected,'sessions')
                if tail:
                    for dt in axis[-11:]:
                        for col,x in zip(cols,tail.pop((t,dt))):col.append(x)
                off,out=native.call('TALIB::NATR',dict(zip(('high','low','close'),cols)))
                check(off==14 and len(out['outReal'])==len(axis)-14,'warmup')
                diff=abs(out['outReal'][-1]-valid[t])
                check(diff<=1e-8,'native mismatch')
                diffs.append(diff)
        check(not tail and len(diffs)==len(valid),'full numerical comparison')
        board_totals={}
        for variant in data['boards']:
            table=page.data[variant]
            board=rows(m.parent/(variant+'.csv'))
            check(len(table)==120 and len(board)==len(risk) and set(risk)=={r['永久ID'] for r in board},'full join')
            count=0
            for i,r in enumerate(board):
                v=risk[r['永久ID']]
                check(v['代码']==r['代码'] and v['信号日']==r['信号日'],'id')
                if i>=20:continue
                pct=v['快照NATR14%']
                count+=int(bool(pct))
                check(table[i*6:i*6+5]==[r['名次'],r['代码'],r['证券名称'],r['百分位得分'],
                    f'{float(pct):.2f}%' if pct else '未知'],'html')
            board_totals[variant]=count
        check(board_totals==info['summary'][line]['boards'],'top totals')
        report[line]=dict(top=board_totals,native_checked=len(diffs),max_abs_error=max(diffs),pool=len(csv_rows))
    result=dict(code=sha(Path(__file__)),parent=sha(p),formal=False,grade='C',reference=REF,
        comparison=report,scope='原生函数复核已展示的非空风险数值，另核全部名单关联、100 个席位与 16 个链接。未验证行情真值和交易可行性。')
    dest=ROOT/('独立复核-'+result['code'][:12]+'.json')
    if not dest.exists():write(dest,result)
    check(read(dest)==result,'verification receipt')
    record('03',dest)
    print(report,dest,sha(dest))

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):verify()
