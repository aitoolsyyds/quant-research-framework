#include <string.h>
#define CIRCBUF_PROLOG(name,type,defaultSize) type *name=0; int name##_Idx=0; int name##_Size=0
#define CIRCBUF_INIT(name,type,size) do{name##_Size=(size);name##_Idx=0;name=(type*)calloc((size),sizeof(type));if(!name)abort();}while(0)
#define CIRCBUF_NEXT(name) do{++name##_Idx;if(name##_Idx>=name##_Size)name##_Idx=0;}while(0)
#define CIRCBUF_DESTROY(name) free(name)
#define CIRCBUF_PROLOG_CLASS(name,type,size) double *name##_flow=0,*name##_volume=0; int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name##_flow=calloc(size,sizeof(double));name##_volume=calloc(size,sizeof(double));if(!name##_flow||!name##_volume)abort();}while(0)
#undef CIRCBUF_PROLOG
#define CIRCBUF_PROLOG(name,type,defaultSize) enum{name##_DefaultSize=(defaultSize)}; type *name=0;int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_LOCAL_ONLY(name,type) type name##_localbuf[name##_DefaultSize];memset(name##_localbuf,0,sizeof(name##_localbuf));name=name##_localbuf;name##_Idx=0;name##_Size=name##_DefaultSize
int ringtest(void){CIRCBUF_PROLOG(z,double,50);CIRCBUF_INIT_LOCAL_ONLY(z,double);for(int j=0;j<50;j++)if(z[j]!=0)return 1;for(int t=0;t<137;t++){z[z_Idx]=t+1;for(int lag=0;lag<50;lag++){int idx=z_Idx-lag;if(idx<0)idx+=50;double expected=t-lag>=0?t-lag+1:0;if(z[idx]!=expected)return 2;}CIRCBUF_NEXT(z);}return 0;}
