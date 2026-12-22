"""C-only signal-day evidence. Reuse R3 without changing prices, eligibility, or ranks."""
from collections import Counter,defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from decimal import Decimal
from time import perf_counter
import os,re,csv
from center import M,guard,check,read,sha,write,external_output_lock
from event_tape import ROOT as FIN
from event_history import tape
from trial_v32 import bind,csvfile,task_check,record,clock
from third_trial_v321 import REPORT as R3,OUT as BOARD,CAPTURE,SNAP3,DAY
from verify_third_trial_v321 import INDEX,VERIFY
from verify_risk_origin_v321 import PAGE as RISK,PROOF
from verify_trial_v32 import rows
from html import escape

CODE=Path(__file__).resolve()
OUT=BOARD/('报送对照-'+sha(CODE)[:12])
REPORT=OUT/'同码核查.json'
PAGE=OUT/'短线双榜.html'
START='2026-12-01'
REASON='入榜依据或未评分原因'
KEYS=['roc10_trend','roc10_reversal']

def upstream(pins):
    task_check()
    for p,h in [(R3,'cd9219672c0b1a0040bd9263abda55fdd75a2ecd2f3575cfc88566b0709b96df'),
                (VERIFY,'5f0b84b54d90c6cb7afded9a55ceeb72086faa8062a0025acceea0729110967d'),
                (PROOF,'042d42ecab49628bf4c72513a57002c77249328bd82a1868d93bb61070b38f50')]:
        bind(p,h,pins)
        meta=read(p)
        check(not meta['returns_read'] and not meta['formal'],'scope')
        for k,v in meta['files'].items():bind(p.parent/k,v,pins)
        for k,v in meta['pins'].items():bind(Path(k),v,pins)
    snap=read(SNAP3)
    check(snap['meta']['signal_days'][0]==START and snap['meta']['signal_days'][-1]==DAY,'window')
    return snap['meta']['signal_days'],{r['symbol']:r for r in snap['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}

def report_state(hit):
    if not hit:return '未检出'
    return '同码有正量报送' if hit['positive'] else '同码无正量报送'

def explain(why,day,row,hit):
    if row is None:before,after='缺行情','供应商缺行情'
    elif Decimal(row['volume'])==0:before,after='无成交','供应商成交量记零'
    else:
        check(Decimal(row['volume'])>0,'volume')
        return why
    old=before+' '+day
    check(why.count(old)==1,'unmatched reason '+why)
    return why.replace(old,after+' '+day+'（FINRA '+report_state(hit)+'）')

def compose(td,stats):
    def href(match):
        s=match[1]
        if s.startswith('#'):return match[0]
        if s in ['../'+k+'.csv' for k in KEYS]:return 'href="'+s[3:]+'"'
        return 'href="'+escape(os.path.relpath((INDEX.parent/s).resolve(),OUT))+'"'
    base=re.sub(r'href="([^"]+)"',href,INDEX.read_text())
    info=f"""<section><h2>哪些股票未能评分</h2>
    <p>144 只未评分。下表区分两端的行情记录。其余 55 只沿用身份、类别、拆股等核验结果，具体见全榜。</p>
    <div class="scroll"><table><thead><tr><th>缺口</th><th>股票数</th><th>缺口日有同码正量报送</th></tr></thead><tbody>
    <tr><td>仅缺 12 月 15 日行情</td><td>21</td><td>{stats['end_only_hit']}（12 月 15 日）</td></tr>
    <tr><td>起点量记零且缺末日行情</td><td>25</td><td>{stats['both_hit']}（12 月 15 日）</td></tr>
    <tr><td>起点量记零，末日有行情</td><td>43</td><td>{stats['start_only_hit']}（12 月 1 日）</td></tr></tbody></table></div>
    <p>12 月 1 日共 68 只成交量记零，其中 {stats['start_hit']} 只当日有同码正量报送。12 月 15 日缺行情 46 只，其中 {stats['end_hit']} 只当日有同码正量报送。FINRA 日表不含收盘价，报送记录未独立确认证券身份。未检出也无法证明停牌或没有交易。保持原版评分和排序。</p>
    <div class="links"><a href="缺口逐股.csv">89 只逐股核查</a><a href="全池逐日.csv">全池 11 日依据</a><a href="{os.path.relpath(RISK,OUT)}">前 40 席风险</a><a href="同码核查.json">依据与限制</a></div></section>"""
    check(base.count('</header>')==1,'layout')
    (td/PAGE.name).write_text(base.replace('</header>','</header>'+info),encoding='utf8')

def run(td):
    pins={}
    days,pool=upstream(pins)
    pages=read(CAPTURE)['pages']
    check(len(days)==11 and len(pool)==2636,'pool')
    headers='日期 代码 永久ID 行情行号 收盘 供应商量 行情状态 FINRA行号 FINRA报送量 报送设施 同日核查 FINRA收件UTC'.split()
    output=[headers]
    obs=defaultdict(dict)
    daily={}
    for d in days:
        meta,reg=tape(d,'CNMS',[0])
        p=FIN/('CNMSshvol'+d.replace('-','')+'.txt')
        bind(p,meta['source']['sha256'],pins)
        bind(p.with_suffix('.json'),meta['meta'],pins)
        stamp=meta['source']['at']
        check(clock(stamp)<=clock(read(R3)['cutoff']),'later receipt')
        rows1=rows(Path(pages[d]['path']))
        q={r['ticker']:(ln,r) for ln,r in enumerate(rows1,2)}
        check(len(q)==len(rows1)==pages[d]['rows'] and all(x['date']==d for x in rows1),'duplicate or date')
        count=Counter()
        for t,s in sorted(pool.items()):
            line,r=q.get(t,(None,None))
            h=reg.get(t)
            v=Decimal(r['volume']) if r else None
            check(v is None or (v.is_finite() and v>=0),'volume')
            state='缺行情' if not r else ('记零' if not v else '正量')
            check((d in s['missing'])==(not r),'manifest')
            count[state]+=1
            if h and h['positive']:count[state+'且同码正量']+=1
            obs[t][d]=(r,h)
            output.append([d,t,s['security_id'],line,r and r['close'],r and r['volume'],state,h and h['line'],
                h and h['raw'][4],h and h['raw'][5],report_state(h),stamp])
        daily[d]=dict(count)
    csvfile(td/'全池逐日.csv',output)
    gaps=['代码 永久ID 按报价缺口分组 起点量 起点报送量 末日报送量 末日报送设施 窗口内缺行情日期 登记末日 交易所状态 逐股依据'.split()]
    stats=Counter()
    for key in KEYS:
        src=rows(BOARD/(key+'.csv'))
        check(len(src)==len({r['代码'] for r in src})==len(pool),'keys')
        new=[list(src[0])]
        for r in src:
            t=r['代码']
            s=pool[t]
            check(r['永久ID']==s['security_id'],'id')
            start,hs=obs[t][START]
            end,he=obs[t][DAY]
            zero=start is not None and Decimal(start['volume'])==0
            hold=end is None
            if zero or hold:
                check(not r['名次'] and not r['ROC10%'],'scored gap')
                if zero:r[REASON]=explain(r[REASON],START,start,hs)
                if hold:r[REASON]=explain(r[REASON],DAY,end,he)
                if key==KEYS[0]:
                    check(start and s['vendor_last_price_date']==max(d for d,(q,h) in obs[t].items() if q),'last date')
                    a=bool(hs and hs['positive'])
                    b=bool(he and he['positive'])
                    group='两端' if zero and hold else ('仅末日' if hold else '仅起点记零')
                    stats[group]+=1
                    stats['start_hit']+=int(zero and a)
                    stats['end_hit']+=int(hold and b)
                    stats['end_only_hit']+=int(hold and not zero and b)
                    stats['both_hit']+=int(hold and zero and b)
                    stats['start_only_hit']+=int(zero and not hold and a)
                    gaps.append([t,s['security_id'],group,start['volume'],hs and hs['raw'][4],he and he['raw'][4],
                        he and he['raw'][5],','.join(s['missing']),s['vendor_last_price_date'],s['financial_status'],r[REASON]])
            check('无成交' not in r[REASON],'unsupported inference')
            new.append(list(r.values()))
        # Keep the validated input serialization, including negative numeric cells.
        dest=td/(key+'.csv')
        with dest.open('w',encoding='utf-8-sig',newline='') as f:csv.writer(f).writerows(new)
        check(rows(dest)==[dict(zip(new[0],r)) for r in new[1:]],'csv fidelity')
    check(stats['两端']==25 and stats['仅末日']==21 and stats['仅起点记零']==43 and len(gaps)==90,'partition')
    csvfile(td/'缺口逐股.csv',[gaps[0]]+sorted(gaps[1:],key=lambda r:(r[2]!='仅末日',r[2]!='两端',-Decimal(r[5] or 0),r[0])))
    compose(td,stats)
    return dict(supersedes='f908c36c1d9d5c17517a097332480d4f567ceaba32b9b7537b4615fc5b1121c5',reason='上一版 CSV 给负 ROC 加文本前缀，复验未通过，禁止使用。',grade='C',formal=False,returns_read=False,source=sha(R3),signal=DAY,pins=pins,code=sha(CODE),
        files={p.name:sha(p) for p in td.iterdir()},stats=dict(stats),daily=daily,rows=len(output)-1,
        definition='https://www.finra.org/finra-data/browse-catalog/short-sale-volume-data/daily-short-sale-volume-files',
        scope='按日期和代码精确匹配 CNMS TotalVolume，报送不等于全市场、同一身份、价格或资格。只更正披露措辞，不替换行情、不看未来结果。')
if __name__=='__main__':
    guard(OUT,3<<30)
    t=perf_counter()
    with external_output_lock(M/'V3.2.lock'),TemporaryDirectory(dir=BOARD) as tmp:
        td=Path(tmp)
        proof=run(td)
        write(td/REPORT.name,proof)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/n)==v for n,v in proof['files'].items()),'readback')
        record('03',REPORT)
        print(PAGE,sha(REPORT),proof['rows'],proof['stats'],round(perf_counter()-t,3))
