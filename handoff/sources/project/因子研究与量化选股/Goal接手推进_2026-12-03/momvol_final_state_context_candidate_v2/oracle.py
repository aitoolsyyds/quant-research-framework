"""Independent truth-table planning interface; no import/call of producer."""
def expected_route(own,unknown):
 assert own in {'SOURCE_NULL','HELD','PENDING_REFERENCE'}and type(unknown)is int and unknown>=0
 if own=='SOURCE_NULL':return ('SOURCE_NULL','SUFFICIENT_ORIGINAL_OWN_NULL')
 if unknown==0:return ('REQUIRES_ORIGINAL_NUMERICAL_BRANCH','FULL_POOL_QUALIFIED_EXECUTE_MOMVOL_FIELDS_QCUT_AND_OUTPUT_COUNT_GATE')
 return ('HELD','INCOMPLETE_FULL_REFERENCE_QUALIFICATION')
