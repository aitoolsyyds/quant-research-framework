"""Original finite+recursive whole128-window-once calculation; API binding only."""
from types import FunctionType
import api
OLD=api.load(api.V1/'capacity.py','_original_recursive_capacity_recovery');ns=vars(OLD)|dict(A=api)
combine=FunctionType(OLD.combine.__code__,ns,OLD.combine.__name__);ns['combine']=combine
audit=FunctionType(OLD.audit.__code__,ns,OLD.audit.__name__)
