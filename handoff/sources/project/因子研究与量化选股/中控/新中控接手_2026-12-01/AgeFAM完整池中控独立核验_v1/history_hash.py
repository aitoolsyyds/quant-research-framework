"""Bounded canonical SHA256 of full17-field last120 rows, not Beta mathematics."""
from collections import deque
from datetime import date,datetime,timezone
import hashlib,json,struct


def scalar(v):
    if v is None:return ['NULL']
    if isinstance(v,bool):return ['bool',int(v)]
    if isinstance(v,int):return ['integer',str(v)]
    if isinstance(v,float):return ['float64_bits',struct.pack('>d',v).hex()]
    if isinstance(v,datetime):return ['UTCtimestamp',v.astimezone(timezone.utc).isoformat()]
    if isinstance(v,date):return ['date',v.isoformat()]
    if isinstance(v,str):return ['string',v]
    raise TypeError(type(v))


def row_hash(row,fields):
    data=json.dumps([scalar(row[f])for f in fields],separators=(',',':'),ensure_ascii=True).encode()
    return hashlib.sha256(data).digest()


class Rolling:
    def __init__(self,targets,fields,diagnostics=(107345,108317,108939),already_retained=False):
        self.targets=set(targets);self.diags=set(diagnostics);self.fields=fields;self.already=already_retained
        self.needed=self.targets|self.diags
        self.current=None;self.bucket=None;self.queue=deque(maxlen=120);self.last_month=None;self.first_month=None;self.total=0
        self.classes={};self.buckets={};self.bucket_state={};self.seen=set()
    def finish(self):
        if self.current is None:return
        keep=list(self.queue)
        if self.current not in self.targets:
            keep=keep[-1:]if self.current in self.diags and self.last_month=='2020-12'else[]
        if keep:
            h=hashlib.sha256(b''.join(keep)).hexdigest()
            self.classes[self.current]={'rows':len(keep),'hash':h,'last_month':self.last_month,'bucket':self.bucket}
            st=self.bucket_state.setdefault(self.bucket,{'hasher':hashlib.sha256(),'rows':0,'classes':[]})
            for x in keep:st['hasher'].update(x)
            st['rows']+=len(keep);st['classes'].append(self.current)
        self.current=None
    def feed(self,row):
        sid=row['permaticker'];bucket=row['v16_bucket']
        if sid!=self.current:
            self.finish()
            if sid in self.seen:raise ValueError('DUPLICATE_NONCONTIGUOUS_CLASS_IN_HISTORY')
            self.seen.add(sid);self.current=sid;self.bucket=bucket;self.queue.clear();self.last_month=None;self.total=0
        if bucket!=self.bucket or(self.last_month is not None and row['month']<=self.last_month):raise ValueError('HISTORY_KEY_ORDER')
        self.total+=1;self.last_month=row['month']
        if self.already:
            if sid not in self.needed:raise ValueError('UNREGISTERED_HISTORY_ID')
            if self.total>(120 if sid in self.targets else 1):raise ValueError('RETAINED_HISTORY_ROW_LIMIT')
        if sid in self.needed:self.queue.append(row_hash(row,self.fields))
    def result(self):
        self.finish()
        self.buckets={b:{'hash':s['hasher'].hexdigest(),'rows':s['rows'],'classes':s['classes']}for b,s in self.bucket_state.items()}
        return {'classes':self.classes,'buckets':self.buckets,'rows':sum(s['rows']for s in self.buckets.values()),'method':'SHA256(ordered rowSHA256), fulltyped17fields withNULL/date/floatbits, last120observed beforefilter; independent perclass/perbucket order andcounts'}
