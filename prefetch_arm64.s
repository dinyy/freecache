#include "textflag.h"

TEXT ·prefetchRead(SB), NOSPLIT, $0-8
	MOVD addr+0(FP), R0
	PRFM (R0), PLDL2KEEP
	RET

TEXT ·prefetchSlotRead(SB), NOSPLIT, $0-8
    MOVD addr+0(FP), R0
    PRFM (R0), PLDL1KEEP
    RET
