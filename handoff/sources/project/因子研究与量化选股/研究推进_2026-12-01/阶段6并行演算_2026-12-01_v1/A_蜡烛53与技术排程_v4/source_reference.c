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
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlhammer/cdlhammer.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdl2crows/cdl2crows.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdl3blackcrows/cdl3blackcrows.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdl3inside/cdl3inside.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdl3linestrike/cdl3linestrike.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdl3outside/cdl3outside.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdl3starsinsouth/cdl3starsinsouth.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdl3whitesoldiers/cdl3whitesoldiers.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlabandonedbaby/cdlabandonedbaby.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdladvanceblock/cdladvanceblock.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlbelthold/cdlbelthold.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlbreakaway/cdlbreakaway.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlclosingmarubozu/cdlclosingmarubozu.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlconcealbabyswall/cdlconcealbabyswall.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlcounterattack/cdlcounterattack.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdldarkcloudcover/cdldarkcloudcover.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdldojistar/cdldojistar.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdleveningdojistar/cdleveningdojistar.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdleveningstar/cdleveningstar.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlgapsidesidewhite/cdlgapsidesidewhite.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlhangingman/cdlhangingman.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlharami/cdlharami.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlharamicross/cdlharamicross.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlhikkake/cdlhikkake.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlhikkakemod/cdlhikkakemod.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlhomingpigeon/cdlhomingpigeon.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlidentical3crows/cdlidentical3crows.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlinneck/cdlinneck.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlinvertedhammer/cdlinvertedhammer.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlkicking/cdlkicking.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlkickingbylength/cdlkickingbylength.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlladderbottom/cdlladderbottom.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdllongline/cdllongline.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlmatchinglow/cdlmatchinglow.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlmathold/cdlmathold.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlmorningdojistar/cdlmorningdojistar.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlmorningstar/cdlmorningstar.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlonneck/cdlonneck.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlpiercing/cdlpiercing.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlrickshawman/cdlrickshawman.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlrisefall3methods/cdlrisefall3methods.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlseparatinglines/cdlseparatinglines.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlshootingstar/cdlshootingstar.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlshortline/cdlshortline.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlstalledpattern/cdlstalledpattern.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlsticksandwich/cdlsticksandwich.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdltakuri/cdltakuri.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdltasukigap/cdltasukigap.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlthrusting/cdlthrusting.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdltristar/cdltristar.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlunique3river/cdlunique3river.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlupsidegap2crows/cdlupsidegap2crows.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cdlxsidegap3methods/cdlxsidegap3methods.c"
