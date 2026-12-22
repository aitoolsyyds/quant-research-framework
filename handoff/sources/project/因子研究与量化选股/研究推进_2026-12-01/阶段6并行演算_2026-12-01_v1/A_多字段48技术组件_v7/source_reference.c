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
enum{TA_MAType_SMA      =  0,TA_MAType_EMA      =  1,TA_MAType_WMA      =  2,TA_MAType_DEMA     =  3,TA_MAType_TEMA     =  4,TA_MAType_TRIMA    =  5,TA_MAType_KAMA     =  6,TA_MAType_MAMA     =  7,TA_MAType_T3       =  8,TA_MAType_HMA      =  9,TA_MAType_DISABLED = 10,TA_MAType_DEFAULT  = 11,TA_MAType_ZLEMA    = 12,TA_MAType_RMA      = 13,TA_MAType_VIDYA    = 14,TA_MAType_ALMA     = 15,TA_MAType_SSF      = 16};
#define TA_UNSTABLE_AUTO(a,b) 0
#define TA_UNSTABLE_OFFSET(a,b) 0
#define TA_GLOBALS_COMPATIBILITY 0
#define TA_COMPATIBILITY_DEFAULT 0
#define TA_COMPATIBILITY_METASTOCK 1
#define TA_BAD_PARAM 2
#define TA_ALLOC_ERR 3
#define TA_INTERNAL_ERROR 5000
#define TA_IS_ZERO(x) (((x)>-TA_EPSILON)&&((x)<TA_EPSILON))
#define TA_IS_ZERO_OR_NEG(x) ((x)<TA_EPSILON)
#define TA_OPAQUE(a,b,c) __asm__ __volatile__("" : "+m"(a), "+m"(b), "+m"(c))
#undef CIRCBUF_PROLOG_CLASS
#undef CIRCBUF_INIT_CLASS
#define CIRCBUF_PROLOG_CLASS(name,type,size) type *name=0;int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name=calloc(size,sizeof(type));if(!name)abort();}while(0)
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_多字段48技术组件_v7/public_helper_lookup/range.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_多字段48技术组件_v7/public_helper_lookup/rounding.c"
int ichimoku_display_shift(int optInTenkanPeriod, int optInKijunPeriod, int optInSenkouBPeriod, int outputIdx);
int ichimoku_lookback(int optInTenkanPeriod, int optInKijunPeriod, int optInSenkouBPeriod);
TA_RetCode ichimoku(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInTenkanPeriod,
   int optInKijunPeriod,
   int optInSenkouBPeriod,
   int *outBegIdx, int *outNBElement,
   double outTenkanSen[],
   double outKijunSen[],
   double outSenkouSpanA[],
   double outSenkouSpanB[]);
int accbands_lookback(int optInTimePeriod);
TA_RetCode accbands(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outRealUpperBand[],
   double outRealMiddleBand[],
   double outRealLowerBand[]);
int alligator_display_shift(int optInJawPeriod, int optInJawShift,
   int optInTeethPeriod, int optInTeethShift,
   int optInLipsPeriod, int optInLipsShift,
   int outputIdx);
int alligator_lookback(int optInJawPeriod, int optInJawShift,
   int optInTeethPeriod, int optInTeethShift,
   int optInLipsPeriod, int optInLipsShift);
TA_RetCode alligator(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInJawPeriod,
   int optInJawShift,
   int optInTeethPeriod,
   int optInTeethShift,
   int optInLipsPeriod,
   int optInLipsShift,
   int *outBegIdx, int *outNBElement,
   double outJaw[],
   double outTeeth[],
   double outLips[]);
int ce_lookback(int optInTimePeriod, double optInMultiplier);
TA_RetCode ce(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   double optInMultiplier,
   int *outBegIdx, int *outNBElement,
   double outRealLong[],
   double outRealShort[]);
int cksp_lookback(int optInTimePeriod, double optInMultiplier, int optInStopPeriod);
TA_RetCode cksp(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   double optInMultiplier,
   int optInStopPeriod,
   int *outBegIdx, int *outNBElement,
   double outHighStop[],
   double outLowStop[]);
int frama_lookback(int optInTimePeriod);
TA_RetCode frama(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int kc_lookback(int optInTimePeriod, int optInATRPeriod, double optInNbDev);
TA_RetCode kc(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int optInATRPeriod,
   double optInNbDev,
   int *outBegIdx, int *outNBElement,
   double outRealUpperBand[],
   double outRealMiddleBand[],
   double outRealLowerBand[]);
int sar_lookback(double        optInAcceleration,                                            double        optInMaximum);
TA_RetCode sar(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   double optInAcceleration,
   double optInMaximum,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int sarext_lookback(double        optInStartValue,                                               double        optInOffsetOnReverse,                                               double        optInAccelerationInitLong,                                               double        optInAccelerationLong,                                               double        optInAccelerationMaxLong,                                               double        optInAccelerationInitShort,                                               double        optInAccelerationShort,                                               double        optInAccelerationMaxShort);
TA_RetCode sarext(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   double optInStartValue,
   double optInOffsetOnReverse,
   double optInAccelerationInitLong,
   double optInAccelerationLong,
   double optInAccelerationMaxLong,
   double optInAccelerationInitShort,
   double optInAccelerationShort,
   double optInAccelerationMaxShort,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int supertrend_lookback(int optInTimePeriod, double optInMultiplier);
TA_RetCode supertrend(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   double optInMultiplier,
   int *outBegIdx, int *outNBElement,
   double outSupertrend[],
   int outTrend[]);
int stoch_lookback(int optInFastK_Period, int optInSlowK_Period, TA_MAType optInSlowK_MAType, int optInSlowD_Period, TA_MAType optInSlowD_MAType);
TA_RetCode stoch(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInFastK_Period,
   int optInSlowK_Period,
   TA_MAType optInSlowK_MAType,
   int optInSlowD_Period,
   TA_MAType optInSlowD_MAType,
   int *outBegIdx, int *outNBElement,
   double outSlowK[],
   double outSlowD[]);
int mfi_lookback(int optInTimePeriod);
TA_RetCode mfi(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   const double inVolume[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int adx_lookback(int optInTimePeriod);
TA_RetCode adx(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ac_lookback(int optInFastPeriod, int optInSlowPeriod, int optInSignalPeriod);
TA_RetCode ac(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInFastPeriod,
   int optInSlowPeriod,
   int optInSignalPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int adxr_lookback(int optInTimePeriod);
TA_RetCode adxr(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ao_lookback(int optInFastPeriod, int optInSlowPeriod);
TA_RetCode ao(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInFastPeriod,
   int optInSlowPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int asi_lookback(double optInLimitMove);
TA_RetCode asi(int startIdx, int endIdx,
   const double inOpen[],
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   double optInLimitMove,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int dx_lookback(int optInTimePeriod);
TA_RetCode dx(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int eri_lookback(int optInTimePeriod);
TA_RetCode eri(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx,
   int *outNBElement,
   double outBullPower[],
   double outBearPower[]);
int fisher_lookback(int optInTimePeriod);
TA_RetCode fisher(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outFisher[], double outTrigger[]);
TA_RetCode fisher_ALT1(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outFisher[], double outTrigger[]);
int fractal_lookback(int optInLeftBars, int optInRightBars);
int fractal_display_shift(int optInLeftBars, int optInRightBars, int outputIdx);
TA_RetCode fractal(int startIdx, int endIdx,
   const double inHigh[], const double inLow[],
   int optInLeftBars, int optInRightBars,
   int *outBegIdx, int *outNBElement,
   int outSwingHigh[], int outSwingLow[]);
int gator_display_shift(int optInJawPeriod, int optInJawShift,
   int optInTeethPeriod, int optInTeethShift,
   int optInLipsPeriod, int optInLipsShift,
   int outputIdx);
int gator_lookback(int optInJawPeriod, int optInJawShift,
   int optInTeethPeriod, int optInTeethShift,
   int optInLipsPeriod, int optInLipsShift);
TA_RetCode gator(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInJawPeriod,
   int optInJawShift,
   int optInTeethPeriod,
   int optInTeethShift,
   int optInLipsPeriod,
   int optInLipsShift,
   int *outBegIdx, int *outNBElement,
   double outUpper[],
   double outLower[]);
int imi_lookback(int optInTimePeriod);
TA_RetCode imi(int startIdx, int endIdx,
   const double inOpen[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int kdj_lookback(int optInFastK_Period, int optInSlowK_Period, TA_MAType optInSlowK_MAType, int optInSlowD_Period, TA_MAType optInSlowD_MAType);
TA_RetCode kdj(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInFastK_Period,
   int optInSlowK_Period,
   TA_MAType optInSlowK_MAType,
   int optInSlowD_Period,
   TA_MAType optInSlowD_MAType,
   int *outBegIdx, int *outNBElement,
   double outK[],
   double outD[],
   double outJ[]);
int macdv_lookback(int optInFastPeriod, int optInSlowPeriod, int optInSignalPeriod);
TA_RetCode macdv(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInFastPeriod,
   int optInSlowPeriod,
   int optInSignalPeriod,
   int *outBegIdx, int *outNBElement,
   double outMACDV[],
   double outMACDVSignal[],
   double outMACDVHist[]);
int minus_di_lookback(int optInTimePeriod);
TA_RetCode minus_di(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int minus_dm_lookback(int optInTimePeriod);
TA_RetCode minus_dm(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int plus_di_lookback(int optInTimePeriod);
TA_RetCode plus_di(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int plus_dm_lookback(int optInTimePeriod);
TA_RetCode plus_dm(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int pso_lookback(int optInFastK_Period, int optInEMAPeriod);
TA_RetCode pso(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInFastK_Period,
   int optInEMAPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
TA_RetCode pso_ALT1(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInFastK_Period,
   int optInEMAPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int qstick_lookback(int optInTimePeriod);
TA_RetCode qstick(int startIdx, int endIdx,
   const double inOpen[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int si_lookback(double optInLimitMove);
TA_RetCode si(int startIdx, int endIdx,
   const double inOpen[],
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   double optInLimitMove,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int smi_lookback(int optInTimePeriod, int optInFastPeriod, int optInSlowPeriod, int optInSignalPeriod);
TA_RetCode smi(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int optInFastPeriod,
   int optInSlowPeriod,
   int optInSignalPeriod,
   int *outBegIdx, int *outNBElement,
   double outSMI[],
   double outSMISignal[]);
int sqzmom_lookback( int optInBBPeriod,
   double optInNbDev,
   int optInKCPeriod,
   double optInFactorWide,
   double optInFactorNormal,
   double optInFactorNarrow );
TA_RetCode sqzmom(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInBBPeriod,
   double optInNbDev,
   int optInKCPeriod,
   double optInFactorWide,
   double optInFactorNormal,
   double optInFactorNarrow,
   int *outBegIdx, int *outNBElement,
   double outMomentum[],
   int outSqueeze[]);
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
int ultosc_lookback(int optInTimePeriod1, int optInTimePeriod2, int optInTimePeriod3);
TA_RetCode ultosc(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod1,
   int optInTimePeriod2,
   int optInTimePeriod3,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int vortex_lookback(int optInTimePeriod);
TA_RetCode vortex(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx,
   int *outNBElement,
   double outPlusVI[],
   double outMinusVI[]);
int wavetrend_lookback(int optInChannelPeriod, int optInAveragePeriod, int optInSignalPeriod);
TA_RetCode wavetrend(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInChannelPeriod,
   int optInAveragePeriod,
   int optInSignalPeriod,
   int *outBegIdx, int *outNBElement,
   double outWT1[],
   double outWT2[]);
int adosc_lookback(int optInFastPeriod, int optInSlowPeriod);
TA_RetCode adosc(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   const double inVolume[],
   int optInFastPeriod,
   int optInSlowPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int efi_lookback(int optInTimePeriod);
TA_RetCode efi(int startIdx, int endIdx,
   const double inClose[],
   const double inVolume[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int emv_lookback(int optInTimePeriod, double optInVolumeDivisor);
TA_RetCode emv(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inVolume[],
   int optInTimePeriod,
   double optInVolumeDivisor,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int kvo_lookback(int optInFastPeriod, int optInSlowPeriod, int optInSignalPeriod);
TA_RetCode kvo(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   const double inVolume[],
   int optInFastPeriod,
   int optInSlowPeriod,
   int optInSignalPeriod,
   int *outBegIdx, int *outNBElement,
   double outKVO[],
   double outKVOSignal[]);
int pvo_lookback(int optInFastPeriod, int optInSlowPeriod, TA_MAType optInMAType);
TA_RetCode pvo(int startIdx, int endIdx,
   const double inVolume[],
   int optInFastPeriod,
   int optInSlowPeriod,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int cvi_lookback(int optInTimePeriod, int optInROCPeriod);
TA_RetCode cvi(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInTimePeriod,
   int optInROCPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int massi_lookback(int optInFastPeriod, int optInSlowPeriod);
TA_RetCode massi(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInFastPeriod,
   int optInSlowPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int rvir_lookback(int optInTimePeriod, int optInStdDevPeriod);
TA_RetCode rvir(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInTimePeriod,
   int optInStdDevPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int zigzag_lookback( double optInSensitivity, int optInMinTrendLength );
TA_RetCode zigzag(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   double optInSensitivity,
   int optInMinTrendLength,
   int *outBegIdx, int *outNBElement,
   double outZigZag[],
   int outTrend[],
   int outPivotIdx[]);
int ha_lookback(void);
TA_RetCode ha(int startIdx, int endIdx,
   const double inOpen[],
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int *outBegIdx, int *outNBElement,
   double outHAOpen[],
   double outHAHigh[],
   double outHALow[],
   double outHAClose[]);
int medprice_lookback(void);
TA_RetCode medprice(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int midprice_lookback(int optInTimePeriod);
TA_RetCode midprice(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
TA_RetCode midprice_ALT1(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int sma_lookback(int optInTimePeriod);
TA_RetCode sma(int startIdx, int endIdx,
   const double *inReal,
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double *outReal);
int rma_lookback(int optInTimePeriod);
TA_RetCode rma(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int atr_lookback(int optInTimePeriod);
TA_RetCode atr(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ema_lookback(int optInTimePeriod);
TA_RetCode ema(int startIdx, int endIdx,
   const double *inReal,
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double *outReal);
int typprice_lookback(void);
TA_RetCode typprice(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int ma_lookback(int optInTimePeriod, TA_MAType optInMAType);
TA_RetCode ma(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   TA_MAType optInMAType,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int linearreg_lookback(int optInTimePeriod);
TA_RetCode linearreg(int startIdx, int endIdx,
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
int trange_lookback(void);
TA_RetCode trange(int startIdx, int endIdx,
   const double inHigh[],
   const double inLow[],
   const double inClose[],
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int rocp_lookback(int optInTimePeriod);
TA_RetCode rocp(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
int rvi_lookback(int optInTimePeriod, int optInStdDevPeriod);
TA_RetCode rvi(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int optInStdDevPeriod,
   int *outBegIdx, int *outNBElement,
   double outReal[]);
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
int vidya_lookback(int optInTimePeriod, int optInCMOPeriod);
TA_RetCode vidya(int startIdx, int endIdx,
   const double inReal[],
   int optInTimePeriod,
   int optInCMOPeriod,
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
int var_lookback(int optInTimePeriod, double optInNbDev);
TA_RetCode pinned_var_impl(int startIdx, int endIdx,
   const double *inReal,
   int optInTimePeriod,
   int *outBegIdx, int *outNBElement,
   double *outReal);
int var(int,int,const double*,int,double,int*,int*,double*);
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ichimoku/ichimoku.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/accbands/accbands.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/alligator/alligator.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ce/ce.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cksp/cksp.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/frama/frama.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/kc/kc.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/sar/sar.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/sarext/sarext.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/supertrend/supertrend.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/stoch/stoch.c"
#undef CIRCBUF_PROLOG_CLASS
#undef CIRCBUF_INIT_CLASS
#define CIRCBUF_PROLOG_CLASS(name,type,size) double *name##_positive=0,*name##_negative=0;int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name##_positive=calloc(size,sizeof(double));name##_negative=calloc(size,sizeof(double));}while(0)
#undef CIRCBUF_DESTROY
#define CIRCBUF_DESTROY(name) do{free(name##_positive);free(name##_negative);}while(0)
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/mfi/mfi.c"
#undef CIRCBUF_PROLOG_CLASS
#undef CIRCBUF_INIT_CLASS
#define CIRCBUF_PROLOG_CLASS(name,type,size) type *name=0;int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name=calloc(size,sizeof(type));if(!name)abort();}while(0)
#undef CIRCBUF_DESTROY
#define CIRCBUF_DESTROY(name) free(name)
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/adx/adx.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ac/ac.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_多字段48技术组件_v7/adxr_buffer_name_only.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ao/ao.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/asi/asi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/dx/dx.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/eri/eri.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/fisher/fisher.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/fractal/fractal.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/gator/gator.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/imi/imi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/kdj/kdj.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/macdv/macdv.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/minus_di/minus_di.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/minus_dm/minus_dm.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/plus_di/plus_di.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/plus_dm/plus_dm.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/pso/pso.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/qstick/qstick.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/si/si.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/smi/smi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/sqzmom/sqzmom.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/stochf/stochf.c"
#undef CIRCBUF_PROLOG_CLASS
#undef CIRCBUF_INIT_CLASS
#define CIRCBUF_PROLOG_CLASS(name,type,size) double *name##_closeMinusTrueLow=0,*name##_trueRange=0;int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name##_closeMinusTrueLow=calloc(size,sizeof(double));name##_trueRange=calloc(size,sizeof(double));}while(0)
#undef CIRCBUF_DESTROY
#define CIRCBUF_DESTROY(name) do{free(name##_closeMinusTrueLow);free(name##_trueRange);}while(0)
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ultosc/ultosc.c"
#undef CIRCBUF_PROLOG_CLASS
#undef CIRCBUF_INIT_CLASS
#define CIRCBUF_PROLOG_CLASS(name,type,size) type *name=0;int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name=calloc(size,sizeof(type));if(!name)abort();}while(0)
#undef CIRCBUF_DESTROY
#define CIRCBUF_DESTROY(name) free(name)
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/vortex/vortex.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/wavetrend/wavetrend.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/adosc/adosc.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/efi/efi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/emv/emv.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/kvo/kvo.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/pvo/pvo.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/cvi/cvi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/massi/massi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rvir/rvir.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/zigzag/zigzag.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ha/ha.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/medprice/medprice.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/midprice/midprice.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/sma/sma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rma/rma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/atr/atr.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ema/ema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/typprice/typprice.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ma/ma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/linearreg/linearreg.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/stddev/stddev.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/trange/trange.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rocp/rocp.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/rvi/rvi.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/alma/alma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/dema/dema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/hma/hma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/kama/kama.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/mama/mama.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/ssf/ssf.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/t3/t3.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/tema/tema.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/trima/trima.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/vidya/vidya.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/wma/wma.c"
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/zlema/zlema.c"
#define var pinned_var_impl
#include "/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input/var/var.c"
#undef var
int var(int s,int e,const double*x,int n,double unused,int*b,int*c,double*y){(void)unused;return pinned_var_impl(s,e,x,n,b,c,y);}
