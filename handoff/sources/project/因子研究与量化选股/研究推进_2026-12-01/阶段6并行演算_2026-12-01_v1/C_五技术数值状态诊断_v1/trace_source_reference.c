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
static double c_rows[4][2048][20];
void c_reset(void){memset(c_rows,0,sizeof(c_rows));}
double* c_trace_data(int f){return &c_rows[f][0][0];}
void c_trace(int f,int t,double sm,double detr,double q,double i,double period,double sp,double n,double re,double im,double phase,double si,double lead,double mode,double days,double tl,double ov,double alpha,double mama,double fama){
 double* p=c_rows[f][t];double v[20]={sm,detr,q,i,period,sp,n,re,im,phase,si,lead,mode,days,tl,ov,alpha,mama,fama,1};for(int j=0;j<20;j++)p[j]=v[j];}

typedef int TA_MAType;
enum {TA_MAType_DEFAULT=-1,TA_MAType_SMA=0,TA_MAType_EMA=1,TA_MAType_WMA=2,TA_MAType_DEMA=3,TA_MAType_TEMA=4,TA_MAType_TRIMA=5,TA_MAType_KAMA=6,TA_MAType_MAMA=7,TA_MAType_T3=8,TA_MAType_HMA=9,TA_MAType_ZLEMA=10,TA_MAType_RMA=11,TA_MAType_VIDYA=12,TA_MAType_ALMA=13,TA_MAType_SSF=14,TA_MAType_DISABLED=15};
#define TA_GLOBALS_COMPATIBILITY 0
#define TA_COMPATIBILITY_DEFAULT 0
#define TA_COMPATIBILITY_METASTOCK 1
#undef CIRCBUF_PROLOG
#define CIRCBUF_PROLOG(name,type,defaultSize) enum{name##_DefaultSize=(defaultSize)}; type *name=0;int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_LOCAL_ONLY(name,type) type name##_localbuf[name##_DefaultSize];memset(name##_localbuf,0,sizeof(name##_localbuf));name=name##_localbuf;name##_Idx=0;name##_Size=name##_DefaultSize
#define TA_BAD_PARAM 2
#define TA_ALLOC_ERR 3
#define TA_INTERNAL_ERROR 5000
#define TA_IS_ZERO(x) (((x)>-TA_EPSILON)&&((x)<TA_EPSILON))
#define TA_IS_ZERO_OR_NEG(x) ((x)<TA_EPSILON)
#define TA_OPAQUE(a,b,c) __asm__ __volatile__("" : "+m"(a), "+m"(b), "+m"(c))
int coppock_lookback(int optInWMAPeriod, int optInROC1Period, int optInROC2Period);
TA_RetCode coppock(int startIdx, int endIdx,
   const double inReal[],
   int optInWMAPeriod,
   int optInROC1Period,
   int optInROC2Period,
   int *outBegIdx,
   int *outNBElement,
   double outReal[]);
int kst_lookback(int optInROC1Period, int optInROC2Period, int optInROC3Period, int optInROC4Period, int optInSMA1Period, int optInSMA2Period, int optInSMA3Period, int optInSMA4Period, int optInSignalPeriod);
TA_RetCode kst(int startIdx, int endIdx,
   const double inReal[],
   int optInROC1Period,
   int optInROC2Period,
   int optInROC3Period,
   int optInROC4Period,
   int optInSMA1Period,
   int optInSMA2Period,
   int optInSMA3Period,
   int optInSMA4Period,
   int optInSignalPeriod,
   int *outBegIdx,
   int *outNBElement,
   double outKST[],
   double outKSTSignal[]);
int kstext_lookback(int optInROC1Period, int optInROC2Period, int optInROC3Period, int optInROC4Period, int optInMA1Period, int optInMA2Period, int optInMA3Period, int optInMA4Period, int optInSignalPeriod, TA_MAType optInROCMAType, TA_MAType optInSignalMAType);
TA_RetCode kstext(int startIdx, int endIdx,
   const double inReal[],
   int optInROC1Period,
   int optInROC2Period,
   int optInROC3Period,
   int optInROC4Period,
   int optInMA1Period,
   int optInMA2Period,
   int optInMA3Period,
   int optInMA4Period,
   int optInSignalPeriod,
   TA_MAType optInROCMAType,
   TA_MAType optInSignalMAType,
   int *outBegIdx,
   int *outNBElement,
   double outKST[],
   double outKSTSignal[]);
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
int vidya_lookback(int optInTimePeriod, int optInCMOPeriod);
TA_RetCode vidya(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int optInCMOPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int cmo_lookback(int optInTimePeriod);
TA_RetCode cmo(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int crsi_lookback(int optInTimePeriod, int optInStreakPeriod, int optInRankPeriod);
TA_RetCode crsi(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int optInStreakPeriod,
   int optInRankPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int dosc_lookback(int optInTimePeriod, int optInFirstPeriod, int optInSecondPeriod, int optInSignalPeriod);
TA_RetCode dosc(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int optInFirstPeriod,
   int optInSecondPeriod,
   int optInSignalPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int stc_lookback(int optInFastPeriod, int optInSlowPeriod, int optInCyclePeriod);
TA_RetCode stc(int startIdx, int endIdx,
   const double inReal[],
   int optInFastPeriod,
   int optInSlowPeriod,
   int optInCyclePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int stochrsi_lookback(int optInTimePeriod, int optInFastK_Period, int optInFastD_Period, TA_MAType optInFastD_MAType);
TA_RetCode stochrsi(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int optInFastK_Period,
   int optInFastD_Period,
   TA_MAType optInFastD_MAType,
   int *outBegIdx, int *outNBElement,
   double outFastK[],
   double outFastD[]);
int tsi_lookback(int optInFirstPeriod, int optInSecondPeriod);
TA_RetCode tsi(int startIdx, int endIdx,
   const double inReal[],
   int optInFirstPeriod,
   int optInSecondPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int rvi_lookback(int optInTimePeriod, int optInStdDevPeriod);
TA_RetCode rvi(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int optInStdDevPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ht_trendline_lookback(void);
TA_RetCode ht_trendline(int startIdx, int endIdx,
   const double inReal[],
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ht_dcphase_lookback(void);
TA_RetCode ht_dcphase(int startIdx, int endIdx,
   const double inReal[],
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ht_sine_lookback(void);
TA_RetCode ht_sine(int startIdx, int endIdx,
   const double inReal[],
   int *outBegIdx, int *outNBElement,
   double outSine[],
   double outLeadSine[]);
int ht_trendmode_lookback(void);
TA_RetCode ht_trendmode(int startIdx, int endIdx,
   const double inReal[],
   int *outBegIdx, int *outNBElement,
   int outInteger[]);
int ma_lookback(int optInTimePeriod, TA_MAType optInMAType);
TA_RetCode ma(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int roc_lookback(int optInTimePeriod);
TA_RetCode roc(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int percentrank_lookback(int optInTimePeriod);
TA_RetCode percentrank(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int rocp_lookback(int optInTimePeriod);
TA_RetCode rocp(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int rsi_lookback(int optInTimePeriod);
TA_RetCode rsi(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ema_lookback(int optInTimePeriod);
TA_RetCode ema(int startIdx, int endIdx,
   const double *inReal,
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double *outReal);
int sma_lookback(int optInTimePeriod);
TA_RetCode sma(int startIdx, int endIdx,
   const double *inReal,
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double *outReal);
int stochf_lookback(int optInFastK_Period, int optInFastD_Period, TA_MAType optInFastD_MAType);
TA_RetCode stochf(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInFastK_Period,
   int optInFastD_Period,
   TA_MAType optInFastD_MAType,
   int *outBegIdx, int *outNBElement,
   double outFastK[],
   double outFastD[]);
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
int dema_lookback(int optInTimePeriod);
TA_RetCode dema(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int hma_lookback(int optInTimePeriod);
TA_RetCode hma(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int rma_lookback(int optInTimePeriod);
TA_RetCode rma(int startIdx, int endIdx,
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
int t3_lookback(int optInTimePeriod, double optInVFactor);
TA_RetCode t3(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   double optInVFactor,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int tema_lookback(int optInTimePeriod);
TA_RetCode tema(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int trima_lookback(int optInTimePeriod);
TA_RetCode trima(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int wma_lookback(int optInTimePeriod);
TA_RetCode wma(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int zlema_lookback(int optInTimePeriod);
TA_RetCode zlema(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int var(int,int,const double*,int,double,int*,int*,double*);
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/coppock/coppock.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/kst/kst.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/kstext/kstext.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/kama/kama.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_五技术数值状态诊断_v1/mama_trace.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/vidya/vidya.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cmo/cmo.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/crsi/crsi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/dosc/dosc.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/stc/stc.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_剩余18与非close接口_v6/stochrsi_declaration_only.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/tsi/tsi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rvi/rvi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ht_trendline/ht_trendline.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_五技术数值状态诊断_v1/ht_dcphase_trace.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_五技术数值状态诊断_v1/ht_sine_trace.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_五技术数值状态诊断_v1/ht_trendmode_trace.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ma/ma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/roc/roc.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/percentrank/percentrank.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rocp/rocp.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rsi/rsi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ema/ema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/sma/sma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/stochf/stochf.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/alma/alma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/dema/dema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/hma/hma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rma/rma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ssf/ssf.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/t3/t3.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/tema/tema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/trima/trima.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/wma/wma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/zlema/zlema.c"
