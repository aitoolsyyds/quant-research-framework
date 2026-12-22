"""Bounded month-block adapter; calls adopted C classification/A18 mathematics."""
from collections import Counter
from pathlib import Path
import sys
import numpy as np
HERE=Path(__file__).resolve().parent;D27=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_Beta全范围实际runner_v27');sys.path.insert(0,str(D27));from support import N

def make_index(parts):
    index={};files={}
    for p in parts:
        files[p['key']]=p
        for sub in p['partitions']:index.setdefault(sub['month'],[]).append({'key':p['key'],'bucket':p['bucket'],**sub})
    return index,files

def blocks(index,max_months=12,workspace_cap=134217728):
    months=sorted(m for m in index if m!='__UNKNOWN_MONTH__');out=[];current=[]
    def needed(names):
        sizes=[sum(p['rows']for p in index[m])for m in names]
        return sum(sizes)*8+max(sizes,default=0)*128+16777216
    for month in months:
        trial=current+[month]
        if current and(len(trial)>max_months or needed(trial)>workspace_cap):out.append({'months':current,'workspace_upper':needed(current)});current=[]
        current.append(month)
        if needed(current)>workspace_cap:raise MemoryError('SINGLE_MONTH_WORKSPACE_BOUND')
    if current:out.append({'months':current,'workspace_upper':needed(current)})
    return out

def consume_block(index,files,months,clocks,reader,kernel=N.K.tail_factor,observer=lambda *_:None):
    capacity={m:sum(x['rows']for x in index[m])for m in months};values={m:np.empty(n,dtype=np.float64)for m,n in capacity.items()};filled=Counter();census=Counter();held=Counter();reasons={m:Counter()for m in months};classes={m:set()for m in months};latest={m:None for m in months};examples={m:[]for m in months};needed={}
    for month in months:
        for p in index[month]:needed.setdefault(p['key'],[]).append(p['row_group'])
    for key,rgs in sorted(needed.items()):
        p=files[key]
        for batch in reader.batches(p['path'],sorted(rgs)):
            observer('block_spool_batch',batch)
            for row in batch.to_pylist():
                if row['date']is None:raise ValueError('UNKNOWN_DATE_NOT_ASSIGNABLE_TO_DECLARED_MONTH')
                month=row['date'].strftime('%Y-%m')
                if month not in values:raise ValueError('MONTH_PARTITION_BODY_MISMATCH')
                census[month]+=1;classes[month].add(row['permaticker']);state,reason=N.C.classify(row['price_index_return'],row['return_status'],row['field_issue_mask'],row['assumed_available_at'],clocks[month],accepted_v16_rules=True);reasons[month][state+':'+reason]+=1
                if state=='VALID':
                    pos=filled[month]
                    if pos>=capacity[month]:raise ValueError('ROW_DUPLICATION_OR_BAD_PARTITION_COUNT')
                    values[month][pos]=row['price_index_return'];filled[month]+=1;at=row['assumed_available_at'];latest[month]=max(latest[month],at)if latest[month]else at
                elif state=='HELD':
                    held[month]+=1
                    if len(examples[month])<10:examples[month].append({'bucket':p['bucket'],'ordinal':row['v16_file_ordinal'],'reason':reason})
    result={}
    for month in months:
        if census[month]!=capacity[month]:raise ValueError('REFERENCE_CENSUS_ROW_LOSS')
        if held[month]:z={'value':None,'status':'HELD_REFERENCE_MONTH'}
        elif not filled[month]:z={'value':None,'status':'NATIVE_EMPTY_AFTER_QUALITY_FILTER'}
        else:z=kernel(values[month][:filled[month]])
        observer('block_math_after_kernel',None)
        if '__UNKNOWN_MONTH__'in index:z.update(value=None,status='HELD_UNKNOWN_DATE_REFERENCE',unknown_date_locator_partitions=index['__UNKNOWN_MONTH__'])
        z.update(month=month,definition_version=N.VERSION,population_rows=census[month],population_classes=len(classes[month]),valid_rows=filled[month],held_rows=held[month],reason_counts=dict(reasons[month]),held_locator_examples=examples[month],reference_assumed_at=clocks[month].isoformat(),latest_valid_assumed_at=latest[month].isoformat()if latest[month]else None,actual_available_at=None,actual_published_at=None,locator_partitions=index[month],block_numeric_array_bytes=sum(a.nbytes for a in values.values()));result[month]=z
    return result
