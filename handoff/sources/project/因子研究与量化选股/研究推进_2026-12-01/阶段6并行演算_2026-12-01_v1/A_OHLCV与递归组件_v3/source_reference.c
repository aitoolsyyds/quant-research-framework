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
#include <stddef.h>
#define TA_UNLIKELY(c) (c)
#define TA_UNSTABLE(a,b) 0
#define IS_FINITE(x) isfinite(x)
#define TA_EPSILON (0.00000000000001)
#define TA_IS_ZERO_SCALED(v,s) (fabs(v)<=(TA_EPSILON*(s)))
#define CIRCBUF_PROLOG_CLASS(name,type,size) double *name##_flow=0,*name##_volume=0; int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name##_flow=calloc(size,sizeof(double));name##_volume=calloc(size,sizeof(double));if(!name##_flow||!name##_volume)abort();}while(0)
#define BodyLong_rangeType 0
#define BodyLong_avgPeriod 10
#define BodyLong_factor 1.0
#define BodyVeryLong_rangeType 0
#define BodyVeryLong_avgPeriod 10
#define BodyVeryLong_factor 3.0
#define BodyShort_rangeType 0
#define BodyShort_avgPeriod 10
#define BodyShort_factor 1.0
#define BodyDoji_rangeType 1
#define BodyDoji_avgPeriod 10
#define BodyDoji_factor 0.1
#define ShadowLong_rangeType 0
#define ShadowLong_avgPeriod 0
#define ShadowLong_factor 1.0
#define ShadowVeryLong_rangeType 0
#define ShadowVeryLong_avgPeriod 0
#define ShadowVeryLong_factor 2.0
#define ShadowShort_rangeType 2
#define ShadowShort_avgPeriod 10
#define ShadowShort_factor 1.0
#define ShadowVeryShort_rangeType 1
#define ShadowVeryShort_avgPeriod 10
#define ShadowVeryShort_factor 0.1
#define Near_rangeType 1
#define Near_avgPeriod 5
#define Near_factor 0.2
#define Far_rangeType 1
#define Far_avgPeriod 5
#define Far_factor 0.6
#define Equal_rangeType 1
#define Equal_avgPeriod 5
#define Equal_factor 0.05
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/helpers/candlestick.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/avgprice/avgprice.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/medprice/medprice.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/typprice/typprice.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/wclprice/wclprice.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/bop/bop.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ibs/ibs.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/marketfi/marketfi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/trange/trange.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/midprice/midprice.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/adr/adr.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rogerssatchell/rogerssatchell.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/aroon/aroon.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/aroonosc/aroonosc.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/willr/willr.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/donchian/donchian.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cci/cci.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/chop/chop.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/choptr/choptr.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/vwma/vwma.c"
#undef CIRCBUF_DESTROY
#define CIRCBUF_DESTROY(name) do{free(name##_flow);free(name##_volume);}while(0)
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cmf/cmf.c"
#undef CIRCBUF_DESTROY
#define CIRCBUF_DESTROY(name) free(name)
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rvol/rvol.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ema/ema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rma/rma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/obv/obv.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ad/ad.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/atr/atr.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/natr/natr.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/nvi/nvi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/pvi/pvi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/pvt/pvt.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/wad/wad.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/vwap/vwap.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdldoji/cdldoji.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlengulfing/cdlengulfing.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlmarubozu/cdlmarubozu.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlspinningtop/cdlspinningtop.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlhighwave/cdlhighwave.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdllongleggeddoji/cdllongleggeddoji.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdldragonflydoji/cdldragonflydoji.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlgravestonedoji/cdlgravestonedoji.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/sma/sma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/linearreg/linearreg.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/linearreg_slope/linearreg_slope.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/linearreg_intercept/linearreg_intercept.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/linearreg_angle/linearreg_angle.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/tsf/tsf.c"
