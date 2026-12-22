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
#include <string.h>
#include <float.h>
typedef int TA_MAType;
enum {TA_MAType_DEFAULT=-1,TA_MAType_SMA=0,TA_MAType_EMA=1,TA_MAType_WMA=2,TA_MAType_DEMA=3,TA_MAType_TEMA=4,TA_MAType_TRIMA=5,TA_MAType_KAMA=6,TA_MAType_MAMA=7,TA_MAType_T3=8,TA_MAType_HMA=9,TA_MAType_ZLEMA=10,TA_MAType_RMA=11,TA_MAType_VIDYA=12,TA_MAType_ALMA=13,TA_MAType_SSF=14,TA_MAType_DISABLED=15};
#define TA_BAD_PARAM 2
#define TA_ALLOC_ERR 3
#define TA_INTERNAL_ERROR 5000
#define TA_IS_ZERO(x) (((x)>-TA_EPSILON)&&((x)<TA_EPSILON))
#define TA_IS_ZERO_OR_NEG(x) ((x)<TA_EPSILON)
#define TA_OPAQUE(a,b,c) __asm__ __volatile__("" : "+m"(a), "+m"(b), "+m"(c))
int alma_lookback(int optInTimePeriod, double optInSigma, double optInOffset);
TA_RetCode alma(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInSigma,
   double optInOffset,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
TA_RetCode alma_ALT1(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInSigma,
   double optInOffset,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int hma_lookback(int optInTimePeriod);
TA_RetCode hma(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int cg_lookback(int optInTimePeriod);
TA_RetCode cg(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int cmou_lookback(int optInTimePeriod);
TA_RetCode cmou(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int cti_lookback(int optInTimePeriod);
TA_RetCode cti(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int dpo_lookback(int optInTimePeriod);
int dpo_display_shift(int optInTimePeriod, int outputIdx);
TA_RetCode dpo(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int er_lookback(int optInTimePeriod);
TA_RetCode er(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx,
   int *outNBElement,
   double outReal[]);
int fosc_lookback(int optInTimePeriod);
TA_RetCode fosc(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int vhf_lookback(int optInTimePeriod);
TA_RetCode vhf(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int kurtosis_lookback(int optInTimePeriod);
TA_RetCode kurtosis(int startIdx, int endIdx,
   const double *inReal,
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double *outReal);
int skew_lookback(int optInTimePeriod);
TA_RetCode skew(int startIdx, int endIdx,
   const double *inReal,
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double *outReal);
int sharpe_lookback(int optInTimePeriod,
   double optInRiskFreeRate,
   double optInAnnualization);
TA_RetCode sharpe(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInRiskFreeRate,
   double optInAnnualization,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int sortino_lookback(int optInTimePeriod,
   double optInMAR,
   double optInAnnualization);
TA_RetCode sortino(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInMAR,
   double optInAnnualization,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int bbands_lookback(int optInTimePeriod, double optInNbDevUp, double optInNbDevDn, TA_MAType optInMAType);
TA_RetCode bbands(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInNbDevUp,
   double optInNbDevDn,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outRealUpperBand[],
   double outRealMiddleBand[],
   double outRealLowerBand[]);
int maenv_lookback(int optInTimePeriod, double optInPercentUp, double optInPercentDn, TA_MAType optInMAType);
TA_RetCode maenv(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInPercentUp,
   double optInPercentDn,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outRealUpperBand[],
   double outRealMiddleBand[],
   double outRealLowerBand[]);
int ma_lookback(int optInTimePeriod, TA_MAType optInMAType);
TA_RetCode ma(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int bbw_lookback(int optInTimePeriod, double optInNbDevUp, double optInNbDevDn, TA_MAType optInMAType);
TA_RetCode bbw(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInNbDevUp,
   double optInNbDevDn,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
TA_RetCode bbw_ALT1(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInNbDevUp,
   double optInNbDevDn,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int percentb_lookback(int optInTimePeriod, double optInNbDevUp, double optInNbDevDn, TA_MAType optInMAType);
TA_RetCode percentb(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInNbDevUp,
   double optInNbDevDn,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
TA_RetCode percentb_ALT1(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInNbDevUp,
   double optInNbDevDn,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
TA_RetCode percentb_ALT2(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInNbDevUp,
   double optInNbDevDn,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int macdext_lookback(int optInFastPeriod, TA_MAType optInFastMAType, int optInSlowPeriod, TA_MAType optInSlowMAType, int optInSignalPeriod, TA_MAType optInSignalMAType);
TA_RetCode macdext(int startIdx, int endIdx,
   const double inReal[],
   int optInFastPeriod,
   TA_MAType optInFastMAType,
   int optInSlowPeriod,
   TA_MAType optInSlowMAType,
   int optInSignalPeriod,
   TA_MAType optInSignalMAType,
   int *outBegIdx, int *outNBElement,
   double outMACD[],
   double outMACDSignal[],
   double outMACDHist[]);
int dema_lookback(int optInTimePeriod);
TA_RetCode dema(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int tema_lookback(int optInTimePeriod);
TA_RetCode tema(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int t3_lookback(int optInTimePeriod, double optInVFactor);
TA_RetCode t3(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInVFactor,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int trix_lookback(int optInTimePeriod);
TA_RetCode trix(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int macd_lookback(int optInFastPeriod, int optInSlowPeriod, int optInSignalPeriod);
TA_RetCode macd(int startIdx, int endIdx,
   const double inReal[],
   int optInFastPeriod,
   int optInSlowPeriod,
   int optInSignalPeriod,
   int *outBegIdx, int *outNBElement,
   double outMACD[],
   double outMACDSignal[],
   double outMACDHist[]);
int macdfix_lookback(int optInSignalPeriod);
TA_RetCode macdfix(int startIdx, int endIdx,
   const double inReal[],
   int optInSignalPeriod,
   int *outBegIdx, int *outNBElement,
   double outMACD[],
   double outMACDSignal[],
   double outMACDHist[]);
int zlema_lookback(int optInTimePeriod);
TA_RetCode zlema(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int mcgd_lookback(int optInTimePeriod);
TA_RetCode mcgd(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ssf_lookback(int optInTimePeriod);
TA_RetCode ssf(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int swak_butter_lookback(int optInTimePeriod);
TA_RetCode swak_butter(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int swak_gauss_lookback(int optInTimePeriod);
TA_RetCode swak_gauss(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int swak_2php_lookback(int optInTimePeriod);
TA_RetCode swak_2php(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int swak_bp_lookback(int optInTimePeriod, double optInDelta);
TA_RetCode swak_bp(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInDelta,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int swak_hp_lookback(int optInTimePeriod);
TA_RetCode swak_hp(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int apo_lookback(int optInFastPeriod, int optInSlowPeriod, TA_MAType optInMAType);
TA_RetCode apo(int startIdx, int endIdx,
   const double inReal[],
   int optInFastPeriod,
   int optInSlowPeriod,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ppo_lookback(int optInFastPeriod, int optInSlowPeriod, TA_MAType optInMAType);
TA_RetCode ppo(int startIdx, int endIdx,
   const double inReal[],
   int optInFastPeriod,
   int optInSlowPeriod,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ht_phasor_lookback(void);
TA_RetCode ht_phasor(int startIdx, int endIdx,
   const double inReal[],
   int *outBegIdx, int *outNBElement,
   double outInPhase[],
   double outQuadrature[]);
int ht_dcperiod_lookback(void);
TA_RetCode ht_dcperiod(int startIdx, int endIdx,
   const double inReal[],
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int wma_lookback(int optInTimePeriod);
TA_RetCode wma(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int stddev_lookback(int optInTimePeriod, double optInNbDev);
TA_RetCode stddev(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInNbDev,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ema_lookback(int optInTimePeriod);
TA_RetCode ema(int startIdx, int endIdx,
   const double *inReal,
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double *outReal);
int kama_lookback(int optInTimePeriod);
TA_RetCode kama(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int mama_lookback(double        optInFastLimit,                                             double        optInSlowLimit);
TA_RetCode mama(int startIdx, int endIdx,
   const double inReal[],
   double optInFastLimit,
   double optInSlowLimit,
   int *outBegIdx, int *outNBElement,
   double outMAMA[],
   double outFAMA[]);
int rma_lookback(int optInTimePeriod);
TA_RetCode rma(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int sma_lookback(int optInTimePeriod);
TA_RetCode sma(int startIdx, int endIdx,
   const double *inReal,
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double *outReal);
int trima_lookback(int optInTimePeriod);
TA_RetCode trima(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int vidya_lookback(int optInTimePeriod, int optInCMOPeriod);
TA_RetCode vidya(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int optInCMOPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int var_lookback(int optInTimePeriod, double optInNbDev);
TA_RetCode pinned_var_impl(int startIdx, int endIdx,
   const double *inReal,
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double *outReal);
int rocr_lookback(int optInTimePeriod);
TA_RetCode rocr(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int var(int,int,const double*,int,double,int*,int*,double*);
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/alma/alma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/hma/hma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cg/cg.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cmou/cmou.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cti/cti.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/dpo/dpo.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/er/er.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/fosc/fosc.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/vhf/vhf.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/kurtosis/kurtosis.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/skew/skew.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/sharpe/sharpe.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/sortino/sortino.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/bbands/bbands.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/maenv/maenv.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ma/ma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/bbw/bbw.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/percentb/percentb.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/macdext/macdext.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/dema/dema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/tema/tema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/t3/t3.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/trix/trix.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/macd/macd.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/macdfix/macdfix.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/zlema/zlema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/mcgd/mcgd.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ssf/ssf.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/swak_butter/swak_butter.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/swak_gauss/swak_gauss.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/swak_2php/swak_2php.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/swak_bp/swak_bp.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/swak_hp/swak_hp.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/apo/apo.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ppo/ppo.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ht_phasor/ht_phasor.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ht_dcperiod/ht_dcperiod.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/wma/wma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/stddev/stddev.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ema/ema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/kama/kama.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/mama/mama.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rma/rma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/sma/sma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/trima/trima.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/vidya/vidya.c"
#define var pinned_var_impl
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/var/var.c"
#undef var
int var(int s,int e,const double*x,int n,double unused,int*b,int*c,double*y){(void)unused;return pinned_var_impl(s,e,x,n,b,c,y);}
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rocr/rocr.c"
