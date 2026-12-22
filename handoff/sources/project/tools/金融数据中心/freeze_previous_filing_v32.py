"""Freeze a separate, non-causal diagnostic before measuring differences. No return reader."""
from pathlib import Path
from tempfile import TemporaryDirectory
from fractions import Fraction
from center import M,sha,check,guard,external_output_lock,read,write,now
from trial_v32 import task_check,record,TASK
from check_gp_v31 import EARLY,PK
from verify_history_boards_v32 import BASE,OUT
HERE=Path(__file__).resolve()
FOLDER=BASE/('较早原报-'+sha(HERE)[:12])
LOCK=FOLDER/'选报与复算规则.json'
ROOT=OUT/'历史排名核对.json'
RULES=dict(branch='earlier-filing-diagnostic-1',grade='C',changes_to_original=0,returns_read=False,
 scope='仅诊断冻结旧锚点 111517 键。原锚点及分支本身可能只在事后知道，不得推定当时可得，不作 A 或 B 级。缺证不填。识别过的线索数量在制定本规则前已知。',
 selection='采用冻结时钟的同一证券同一原报分支。模型时间和四个月末之后下一交易日收盘均须不晚于原截止。按报告期、文件日、原行号逆序，同月冲突隔离。先取最近窗口再验，不因金额或名次继续回退。最新期距观察5至18个月，最早不超过32个月。',
 depend='仅证据匹配且无原规则以外阻塞的键。须旧目录已核、同一申报及主体、接收不晚、无版本冲突或修改提示、同币种、期末资产一致。相同有序行号必须在更早观察已按原规则产生金额核对结果，原始归档可回查。交易所及产品限制继续适用。',
 formula='ARY 取直接年度毛利，原字段为空时用收入减成本。ARQ 严格连续四季单季收入减成本后求和。两者均除以末期总资产，精确有理数。资产非正、缺失、日期冲突不补。已算相同窗口必须与逐项复算一致。',
 checks=['ARY 毛利30 / 资产120 = 1/4','ARY 收入90减成本60，资产120 = 1/4','ARQ 四季毛利 5、6、7、8，末资产130 = 1/5','缺季、零资产、晚到和错序均不补'],
 compare='冻结原始全观察集。对照单项毛利、同池动量、同池毛利、等权榜，逐月核对可算数、前20进入、移出、位置改变、不足20的期数。分数按平均秩百分位，按永久ID稳定展示。不改变方法或阈值。')
def eligible(r):
    return (r['evidence_match'] and r['received'] and r['indexed'] and not r['released']
       and r['timing_grade']=='C' and r['earlier_state']=='EARLIER_CANDIDATE' and r['previous_d']<r['d']
       and r['previous_amount']=='WINDOW_AMOUNT_CHECKED' and 5<=r['earlier_age']<=18
       and r['axis_ok'] and r['same_filing'] and r['single_version'] and r['assets_match']
       and not r['notice_review'] and not r['venue_hold'] and not r['any_alert'])
def ratio(route,parts):
    if len(parts)!={'ARY':1,'ARQ':4}[route] or not parts[-1][3]:return None
    assets=Fraction(parts[-1][3])
    if assets<=0:return None
    if route=='ARY' and parts[0][0] not in (None,''):return Fraction(parts[0][0])/assets
    if any(s in (None,'') or c in (None,'') for _,s,c,_ in parts):return None
    return sum((Fraction(s)-Fraction(c) for _,s,c,_ in parts),Fraction(0))/assets
def freeze():
    task_check()
    guard(FOLDER)
    check(ratio('ARY',[(30,None,None,120)])==ratio('ARY',[(None,90,60,120)])==Fraction(1,4),'annual')
    check(ratio('ARQ',[(None,n+2,2,130) for n in (5,6,7,8)])==Fraction(1,5)
          and ratio('ARQ',[(1,2,1,2)]) is None and ratio('ARY',[(3,2,1,0)]) is None,'four quarters')
    binds={ROOT:'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8',
      EARLY:'8dac127817319ecbabdf8cb019858612d2107a00f2f29f2701f4f83dfe2c1979',
      PK:'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b',
      HERE.with_name('research_gp_clock.py'):'966ff2c698e123c16b12f222faf34bb99030f53e7072420658c04b7364e88c5f',
      HERE.with_name('earlier_v31.py'):'2f246f67150c38e9d183577881dd8d058e4075ace12e6fe8e4920a8880ba4451',
      HERE:sha(HERE),TASK:sha(TASK)}
    check(all(sha(p)==h for p,h in binds.items()),'source')
    body=dict(rules=RULES,inputs={str(k):v for k,v in binds.items()},formal=False)
    if not LOCK.exists():
        FOLDER.mkdir(exist_ok=True)
        write(LOCK,dict(body,frozen=now()))
    check(read(LOCK)==dict(body,frozen=read(LOCK)['frozen']),'freeze')
    record('03',LOCK)
    print(LOCK,sha(LOCK),read(LOCK)['frozen'])
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):freeze()
