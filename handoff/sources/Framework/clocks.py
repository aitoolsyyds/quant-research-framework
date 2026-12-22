"""Frozen XNAS alias schedule. Only historical research clocks, never current entitlement."""
from pathlib import Path
import csv, gzip, hashlib, io
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
CALENDAR = ROOT / '05_数据与运行支撑/项目地图/V1.2并行分派/monthly/wave9/month61.29.2018/run_002/bucket_29/verified_input_v1/XNAS_alias_schedule_1971_2026.csv.gz'
PIN = 'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'
NY = ZoneInfo('America/New_York')
def local(value):
    instant=datetime.fromisoformat(value)
    if instant.utcoffset() is None:
        raise ValueError('缺时区')
    return instant.astimezone(NY)

def schedule():
    raw=CALENDAR.read_bytes()
    if hashlib.sha256(raw).hexdigest()!=PIN:
        raise ValueError('日历版本改变')
    result={}
    for row in csv.DictReader(io.StringIO(gzip.decompress(raw).decode())):
        date=row['session_date']
        if not '2015-01-01'<=date<='2020-12-31':
            continue
        a,b=local(row['open']),local(row['close'])
        if date in result or a>=b or not a.date().isoformat()==b.date().isoformat()==date:
            raise ValueError('交易日冲突')
        result[date]=(a,b)
    if len(result)!=1511 or sorted(result)!=list(result):
        raise ValueError('日历缺口或错序')
    return result

def window(line,observed,calendar):
    days=list(calendar)
    monthly=line=='long'
    if line not in ('long','short'):
        raise ValueError('未知期限')
    grid=list({d[:7]:d for d in days}.values()) if monthly else days
    if observed not in grid:
        raise ValueError('非月末或非交易日')
    pos=grid.index(observed)
    i=days.index(observed)
    depth=12 if monthly else 10
    if pos+(2 if monthly else 3)>=len(grid):
        raise ValueError('窗口越过开发段')
    cutoff=calendar[days[i+int(not monthly)]][1]
    action=calendar[days[i+(1 if monthly else 2)]][0]
    end=calendar[days[days.index(grid[pos+1])+1] if monthly else days[i+3]][0]
    return dict(observed=observed,first=grid[pos-depth] if pos>=depth else '',
                last=grid[pos-1] if monthly and pos>0 else (observed if not monthly else ''),
                cutoff=cutoff.isoformat(),signal=(cutoff+timedelta(seconds=1)).isoformat(),
                action=action.isoformat(),end=end.isoformat())

def verify(packet,rule):
    cal=schedule()
    expected=window(packet['line'],packet['observed'],cal)
    if rule!='gross_profit_assets' and (not expected['first'] or
        (packet['first'],packet['last'])!=(expected['first'],expected['last'])):
        raise ValueError('回看越界或端点错位')
    if any(local(packet[k])!=local(expected[k]) for k in ('cutoff','signal','action')):
        raise ValueError('不符冻结交易时钟')
    if local(packet['expires'])>local(expected['end']):
        raise ValueError('有效期超过窗口')
    return inputs(packet,cal) if rule!='gross_profit_assets' else {}

def inputs(packet,calendar):
    days=list(calendar)
    monthly=packet['line']=='long'
    if monthly:
        days=list({d[:7]:d for d in days}.values())
    first,last=packet['first'],packet['last']
    dates=days[days.index(first):days.index(last)+1]
    if len(dates)!=(12 if monthly else 11):
        raise ValueError('历史长度不足')
    return {day:calendar[day][1] for day in dates}
