//! The instruction set: Lua 5.1's 38 register-machine opcodes in its
//! 32-bit encoding (6 bits of opcode, A in 8 bits, then C and B in 9 bits
//! each, or one 18-bit Bx / signed sBx).
//!
//! The compiler mirrors the reference's register allocation on purpose:
//! which instruction loaded a register is how a runtime error finds the
//! name it reports ("attempt to index field 'x'"), and the size hints and
//! batches a table constructor compiles to decide the table's layout.

pub(crate) const OP_MOVE: u32 = 0;
pub(crate) const OP_LOADK: u32 = 1;
pub(crate) const OP_LOADBOOL: u32 = 2;
pub(crate) const OP_LOADNIL: u32 = 3;
pub(crate) const OP_GETUPVAL: u32 = 4;
pub(crate) const OP_GETGLOBAL: u32 = 5;
pub(crate) const OP_GETTABLE: u32 = 6;
pub(crate) const OP_SETGLOBAL: u32 = 7;
pub(crate) const OP_SETUPVAL: u32 = 8;
pub(crate) const OP_SETTABLE: u32 = 9;
pub(crate) const OP_NEWTABLE: u32 = 10;
pub(crate) const OP_SELF: u32 = 11;
pub(crate) const OP_ADD: u32 = 12;
pub(crate) const OP_SUB: u32 = 13;
pub(crate) const OP_MUL: u32 = 14;
pub(crate) const OP_DIV: u32 = 15;
pub(crate) const OP_MOD: u32 = 16;
pub(crate) const OP_POW: u32 = 17;
pub(crate) const OP_UNM: u32 = 18;
pub(crate) const OP_NOT: u32 = 19;
pub(crate) const OP_LEN: u32 = 20;
pub(crate) const OP_CONCAT: u32 = 21;
pub(crate) const OP_JMP: u32 = 22;
pub(crate) const OP_EQ: u32 = 23;
pub(crate) const OP_LT: u32 = 24;
pub(crate) const OP_LE: u32 = 25;
pub(crate) const OP_TEST: u32 = 26;
pub(crate) const OP_TESTSET: u32 = 27;
pub(crate) const OP_CALL: u32 = 28;
pub(crate) const OP_TAILCALL: u32 = 29;
pub(crate) const OP_RETURN: u32 = 30;
pub(crate) const OP_FORLOOP: u32 = 31;
pub(crate) const OP_FORPREP: u32 = 32;
pub(crate) const OP_TFORLOOP: u32 = 33;
pub(crate) const OP_SETLIST: u32 = 34;
pub(crate) const OP_CLOSE: u32 = 35;
pub(crate) const OP_CLOSURE: u32 = 36;
pub(crate) const OP_VARARG: u32 = 37;

pub(crate) const MAXARG_BX: u32 = (1 << 18) - 1;
pub(crate) const MAXARG_SBX: i32 = (MAXARG_BX >> 1) as i32;
pub(crate) const MAXARG_C: u32 = (1 << 9) - 1;
/// Bit that marks a B or C operand as a constant index.
pub(crate) const BITRK: u32 = 1 << 8;
pub(crate) const MAXINDEXRK: u32 = BITRK - 1;
pub(crate) const NO_REG: u32 = 255;
/// Elements a table constructor stores per `SETLIST`.
pub(crate) const FIELDS_PER_FLUSH: u32 = 50;

#[inline(always)]
pub(crate) fn op(i: u32) -> u32 {
    i & 0x3f
}
#[inline(always)]
pub(crate) fn a(i: u32) -> usize {
    ((i >> 6) & 0xff) as usize
}
#[inline(always)]
pub(crate) fn c(i: u32) -> usize {
    ((i >> 14) & 0x1ff) as usize
}
#[inline(always)]
pub(crate) fn b(i: u32) -> usize {
    ((i >> 23) & 0x1ff) as usize
}
#[inline(always)]
pub(crate) fn bx(i: u32) -> usize {
    (i >> 14) as usize
}
#[inline(always)]
pub(crate) fn sbx(i: u32) -> i32 {
    (i >> 14) as i32 - MAXARG_SBX
}

pub(crate) fn abc(o: u32, a: u32, b: u32, c: u32) -> u32 {
    o | ((a & 0xff) << 6) | ((c & 0x1ff) << 14) | ((b & 0x1ff) << 23)
}
pub(crate) fn abx(o: u32, a: u32, bx: u32) -> u32 {
    o | ((a & 0xff) << 6) | ((bx & MAXARG_BX) << 14)
}
pub(crate) fn set_a(i: &mut u32, a: u32) {
    *i = (*i & !(0xff << 6)) | ((a & 0xff) << 6);
}
pub(crate) fn set_b(i: &mut u32, b: u32) {
    *i = (*i & !(0x1ff << 23)) | ((b & 0x1ff) << 23);
}
pub(crate) fn set_c(i: &mut u32, c: u32) {
    *i = (*i & !(0x1ff << 14)) | ((c & 0x1ff) << 14);
}
pub(crate) fn set_sbx(i: &mut u32, s: i32) {
    *i = (*i & 0x3fff) | ((((s + MAXARG_SBX) as u32) & MAXARG_BX) << 14);
}
pub(crate) fn set_op(i: &mut u32, o: u32) {
    *i = (*i & !0x3f) | o;
}

/// Is this operand a constant index rather than a register?
#[inline(always)]
pub(crate) fn isk(x: usize) -> bool {
    x & (BITRK as usize) != 0
}

/// Does this opcode test something and skip the jump that follows it?
pub(crate) fn is_test(o: u32) -> bool {
    matches!(o, OP_EQ | OP_LT | OP_LE | OP_TEST | OP_TESTSET)
}
