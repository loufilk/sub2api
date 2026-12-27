#include "textflag.h"

// func plainAVX2(b []byte, html bool) int
// Caller guarantees len(b) >= 32. Overlap the last block for short tails.
TEXT ·plainAVX2(SB), NOSPLIT, $0-40
	MOVQ b_base+0(FP), SI
	MOVQ b_len+8(FP), CX
	SUBQ $32, CX
	XORL AX, AX
	MOVL $0x20, DX
	VMOVD DX, X0
	VPBROADCASTB X0, Y0
	MOVL $0x22, DX
	VMOVD DX, X1
	VPBROADCASTB X1, Y1
	MOVL $0x5c, DX
	VMOVD DX, X2
	VPBROADCASTB X2, Y2
	CMPB html+24(FP), $0
	JEQ loop

	// The escaping pass also stops before '&', '<' and '>'.
	MOVL $0x26, DX
	VMOVD DX, X7
	VPBROADCASTB X7, Y7
	MOVL $0x3c, DX
	VMOVD DX, X8
	VPBROADCASTB X8, Y8
	MOVL $0x3e, DX
	VMOVD DX, X9
	VPBROADCASTB X9, Y9
htmlLoop:
	VMOVDQU (SI)(AX*1), Y3
	VPCMPGTB Y3, Y0, Y4
	VPCMPEQB Y3, Y1, Y5
	VPCMPEQB Y3, Y2, Y6
	VPCMPEQB Y3, Y7, Y10
	VPCMPEQB Y3, Y8, Y11
	VPCMPEQB Y3, Y9, Y12
	VPOR Y4, Y5, Y5
	VPOR Y6, Y10, Y10
	VPOR Y11, Y12, Y12
	VPOR Y5, Y10, Y10
	VPOR Y10, Y12, Y12
	VPMOVMSKB Y12, DX
	TESTL DX, DX
	JNE found
	ADDQ $32, AX
	CMPQ AX, CX
	JLE htmlLoop
	CMPQ AX, b_len+8(FP)
	JE done
	MOVQ CX, AX
	JMP htmlLoop

loop:
	VMOVDQU (SI)(AX*1), Y3
	// Signed comparison also catches all bytes with the high bit set.
	VPCMPGTB Y3, Y0, Y4
	VPCMPEQB Y3, Y1, Y5
	VPCMPEQB Y3, Y2, Y6
	VPOR Y4, Y5, Y5
	VPOR Y5, Y6, Y6
	VPMOVMSKB Y6, DX
	TESTL DX, DX
	JNE found
	ADDQ $32, AX
	CMPQ AX, CX
	JLE loop
	CMPQ AX, b_len+8(FP)
	JE done
	MOVQ CX, AX
	JMP loop

found:
	BSFL DX, DX
	ADDQ DX, AX
done:
	MOVQ AX, ret+32(FP)
	VZEROUPPER
	RET
