"""Streaming latest source per native/score interval,then backward carry onto canonical keys."""
import numpy as np


def latest_in_batch(flat_keys,source_days,source_ordinals):
    """Return positions of latest date in each unique native/score slot;reject date ties."""
    if not len(flat_keys):return np.array([],dtype=np.int64)
    order=np.lexsort((source_ordinals,source_days,flat_keys));keys=flat_keys[order];days=source_days[order]
    if np.any((keys[1:]==keys[:-1])&(days[1:]==days[:-1])):
        raise ValueError('duplicate native source date in batch')
    ends=np.r_[keys[1:]!=keys[:-1],True]
    return order[ends]


def carried_cells(best_days,key_native_positions,key_month_positions,month_count):
    """Only backward carry;missing slots do not turn into synthetic observations."""
    matrix=best_days.reshape(-1,month_count)
    slots=np.maximum.accumulate(np.where(matrix>=0,np.arange(month_count)[None,:],-1),axis=1)
    chosen=slots[key_native_positions,key_month_positions]
    has=chosen>=0
    cells=key_native_positions*month_count+np.maximum(chosen,0)
    return cells,has
