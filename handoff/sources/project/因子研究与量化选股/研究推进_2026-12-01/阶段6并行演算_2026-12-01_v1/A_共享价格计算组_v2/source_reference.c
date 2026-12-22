#include <math.h>
#include <stdlib.h>
typedef int TA_RetCode;
#define TA_SUCCESS 0
#define TA_UNROLL(n)
#define min(a,b) ((a)<(b)?(a):(b))
#define max(a,b) ((a)>(b)?(a):(b))
#define CIRCBUF_PROLOG(name,type,defaultSize) type *name=0; int name##_Idx=0; int name##_Size=0
#define CIRCBUF_INIT(name,type,size) do{name##_Size=(size);name##_Idx=0;name=(type*)calloc((size),sizeof(type));if(!name)abort();}while(0)
#define CIRCBUF_NEXT(name) do{++name##_Idx;if(name##_Idx>=name##_Size)name##_Idx=0;}while(0)
#define CIRCBUF_DESTROY(name) free(name)
#define var pinned_var_impl
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/var/var.c"
#undef var
int var(int s,int e,const double*x,int n,double unused,int*b,int*c,double*y){(void)unused;return pinned_var_impl(s,e,x,n,b,c,y); }
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rocp/rocp.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rocr/rocr.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rocr100/rocr100.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/midpoint/midpoint.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/stddev/stddev.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/median/median.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/percentile/percentile.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/percentrank/percentrank.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/avgdev/avgdev.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/wma/wma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/trima/trima.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/linearreg/linearreg.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/linearreg_slope/linearreg_slope.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/linearreg_intercept/linearreg_intercept.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/linearreg_angle/linearreg_angle.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/tsf/tsf.c"
