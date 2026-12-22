"""Same original capacity code; outside numerical public scope, v2 API binding only."""
import api
OLD=api.load(api.V1/'capacity.py','_frozen_v1_recursive_capacity')
combine=OLD.combine
audit=OLD.audit
