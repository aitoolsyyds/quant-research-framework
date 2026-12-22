"""Trading cutoffs and immutable point-in-time input selection. No request or scheduling."""
from bisect import bisect_right
from dataclasses import dataclass
from datetime import datetime,timedelta,timezone
from zoneinfo import ZoneInfo
import csv,gzip,re
from center import check,sha


def utc(value):
    dt=datetime.fromisoformat(value) if isinstance(value,str) else value
    check(dt.utcoffset() is not None,'timezone required')
    return dt.astimezone(timezone.utc)


class Sessions:
    def __init__(self,calendar,digest):
        check(sha(calendar)==digest,'calendar drift')
        with gzip.open(calendar,'rt') as f:
            pairs=[(r['session_date'],utc(r['close'])) for r in csv.DictReader(f)]
        self.days=[r[0] for r in pairs]
        self.cuts=[r[1]+timedelta(seconds=1) for r in pairs]
        check(self.days==sorted(set(self.days)) and self.cuts==sorted(set(self.cuts))
              and all(day==str(dt.astimezone(ZoneInfo('America/New_York')).date()) for day,dt in pairs),'calendar')
        self.ends=[i for i,d in enumerate(self.days[:-1]) if self.days[i+1][:7]!=d[:7]]

    def plan(self,instant):
        i=bisect_right(self.cuts,utc(instant))-1
        check(i>=11 and i+1<len(self.days),'unbounded next decision')
        k=bisect_right(self.ends,i)-1
        check(k>=12,'insufficient month warmup')
        j=self.ends[k]
        return dict(long=dict(signal=self.days[j],cut=self.cuts[j],days=[self.days[n] for n in self.ends[k-12:k]]),
                    short=dict(signal=self.days[i-1],cut=self.cuts[i],days=self.days[i-11:i]),
                    pending=dict(signal=self.days[i],cut=self.cuts[i+1],days=self.days[i-10:i+1]))


@dataclass(frozen=True)
class Version:
    kind:str
    day:str
    received:datetime
    digest:str
    path:str


def select_version(versions,kind,day,cut):
    matching=[v for v in versions if v.kind==kind and v.day==day]
    visible=[v for v in matching if utc(v.received)<=utc(cut)]
    if not visible:
        return ('LATE' if matching else 'MISSING'),None
    newest=max(utc(v.received) for v in visible)
    candidates=[v for v in visible if utc(v.received)==newest]
    if len({v.digest for v in candidates})!=1:
        return 'CONFLICT',None
    return 'RECEIVED',min(candidates,key=lambda v:v.path)


def capture_version(data,meta,kind,day):
    check(re.fullmatch('[0-9a-f]{64}',meta['sha256']) and sha(data)==meta['sha256'],'source bytes')
    received=utc(meta['received'])
    check(utc(meta['requested'])<=received,'capture order')
    return Version(kind,day,received,meta['sha256'],str(data))
