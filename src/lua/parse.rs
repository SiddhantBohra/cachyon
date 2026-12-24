//! The compiler: a one-pass recursive-descent parser that emits register
//! bytecode as it reads, with no syntax tree in between.
//!
//! The structure (expression descriptors that delay code until the value's
//! destination is known, jump lists threaded through the jump instructions
//! themselves, registers handed out like a stack) follows the reference
//! compiler, so the same source compiles to the same instructions with the
//! same registers, constants and line numbers. Error messages that name a
//! variable, and the layout of tables built by constructors, depend on it.

use std::collections::HashMap;
use std::sync::atomic::AtomicU32;
use std::sync::Arc;

use super::lex::{tok2str, Lexer, SyntaxError, Tok};
use super::opcode::*;
use super::table::int2fb;
use super::value::{LStr, StrPool, Value};

/// A local variable's name and the instructions it is live for.
pub(crate) struct LocVar {
    pub(crate) name: LStr,
    pub(crate) startpc: i32,
    pub(crate) endpc: i32,
}

pub(crate) const VARARG_HASARG: u8 = 1;
pub(crate) const VARARG_ISVARARG: u8 = 2;
pub(crate) const VARARG_NEEDSARG: u8 = 4;

/// A compiled function.
pub struct Proto {
    pub(crate) code: Vec<u32>,
    pub(crate) k: Vec<Value>,
    pub(crate) p: Vec<Arc<Proto>>,
    pub(crate) lineinfo: Vec<i32>,
    pub(crate) locvars: Vec<LocVar>,
    pub(crate) upvalues: Vec<LStr>,
    pub(crate) source: LStr,
    pub(crate) linedefined: i32,
    pub(crate) lastlinedefined: i32,
    pub(crate) nups: u8,
    pub(crate) numparams: u8,
    pub(crate) is_vararg: u8,
    pub(crate) maxstacksize: u8,
    /// The collection that last marked this function's constants.
    pub(crate) gc_epoch: AtomicU32,
}

const NO_JUMP: i32 = -1;
const MAXSTACK: i32 = 250;
const MAXVARS: usize = 200;
const MAXUPVALUES: usize = 60;
const MAXCCALLS: u32 = 200;
const MULTRET: i32 = -1;

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord)]
enum K {
    Void,
    Nil,
    True,
    False,
    /// `info` is a constant index.
    Const,
    /// `nval` is the number.
    Num,
    /// `info` is the register of a local.
    Local,
    /// `info` is an upvalue index.
    Upval,
    /// `info` is the constant index of the name.
    Global,
    /// `info` is the table's register, `aux` the key's register or constant.
    Indexed,
    /// `info` is the pc of the jump.
    Jmp,
    /// `info` is the pc of an instruction whose target register is open.
    Relocable,
    /// `info` is the register holding the value.
    NonReloc,
    /// `info` is the pc of the call.
    Call,
    /// `info` is the pc of the `VARARG`.
    Vararg,
}

#[derive(Clone, Copy)]
struct Exp {
    k: K,
    info: i32,
    aux: i32,
    nval: f64,
    /// Jumps taken when the expression is true.
    t: i32,
    /// Jumps taken when it is false.
    f: i32,
}

impl Exp {
    fn new(k: K, info: i32) -> Exp {
        Exp { k, info, aux: 0, nval: 0.0, t: NO_JUMP, f: NO_JUMP }
    }
    fn has_jumps(&self) -> bool {
        self.t != self.f
    }
    fn is_numeral(&self) -> bool {
        self.k == K::Num && self.t == NO_JUMP && self.f == NO_JUMP
    }
}

fn has_multret(k: K) -> bool {
    k == K::Call || k == K::Vararg
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum ConstKey {
    Nil,
    Bool(bool),
    Num(u64),
    Str(u32),
}

struct Block {
    breaklist: i32,
    nactvar: usize,
    upval: bool,
    breakable: bool,
}

struct FuncState {
    code: Vec<u32>,
    lineinfo: Vec<i32>,
    k: Vec<Value>,
    kmap: HashMap<ConstKey, i32>,
    p: Vec<Arc<Proto>>,
    locvars: Vec<LocVar>,
    upvalue_names: Vec<LStr>,
    /// For each upvalue: is it a local of the enclosing function (else one
    /// of its upvalues), and which.
    upvalues: Vec<(K, i32)>,
    /// Indices into `locvars` of the declared locals; the first `nactvar`
    /// are in scope.
    actvar: Vec<u16>,
    nactvar: usize,
    blocks: Vec<Block>,
    lasttarget: i32,
    jpc: i32,
    freereg: i32,
    linedefined: i32,
    lastlinedefined: i32,
    numparams: u8,
    is_vararg: u8,
    maxstacksize: u8,
}

impl FuncState {
    fn new() -> FuncState {
        FuncState {
            code: Vec::new(),
            lineinfo: Vec::new(),
            k: Vec::new(),
            kmap: HashMap::new(),
            p: Vec::new(),
            locvars: Vec::new(),
            upvalue_names: Vec::new(),
            upvalues: Vec::new(),
            actvar: Vec::new(),
            nactvar: 0,
            blocks: Vec::new(),
            lasttarget: -1,
            jpc: NO_JUMP,
            freereg: 0,
            linedefined: 0,
            lastlinedefined: 0,
            numparams: 0,
            is_vararg: 0,
            maxstacksize: 2,
        }
    }
    fn pc(&self) -> i32 {
        self.code.len() as i32
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
    Concat,
    Ne,
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UnOp {
    Minus,
    Not,
    Len,
}

fn binop_of(t: Tok) -> Option<BinOp> {
    Some(match t {
        Tok::Ch(b'+') => BinOp::Add,
        Tok::Ch(b'-') => BinOp::Sub,
        Tok::Ch(b'*') => BinOp::Mul,
        Tok::Ch(b'/') => BinOp::Div,
        Tok::Ch(b'%') => BinOp::Mod,
        Tok::Ch(b'^') => BinOp::Pow,
        Tok::Concat => BinOp::Concat,
        Tok::Ne => BinOp::Ne,
        Tok::Eq => BinOp::Eq,
        Tok::Ch(b'<') => BinOp::Lt,
        Tok::Le => BinOp::Le,
        Tok::Ch(b'>') => BinOp::Gt,
        Tok::Ge => BinOp::Ge,
        Tok::And => BinOp::And,
        Tok::Or => BinOp::Or,
        _ => return None,
    })
}

/// Left and right binding power of each binary operator.
fn priority(op: BinOp) -> (u32, u32) {
    match op {
        BinOp::Add | BinOp::Sub => (6, 6),
        BinOp::Mul | BinOp::Div | BinOp::Mod => (7, 7),
        BinOp::Pow => (10, 9),
        BinOp::Concat => (5, 4),
        BinOp::Ne | BinOp::Eq | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => (3, 3),
        BinOp::And => (2, 2),
        BinOp::Or => (1, 1),
    }
}

const UNARY_PRIORITY: u32 = 8;

type PResult<T> = Result<T, SyntaxError>;

struct Parser<'a> {
    lx: Lexer<'a>,
    fs: Vec<FuncState>,
    nccalls: u32,
    /// The first error raised by the code generator; the parser stops at
    /// the next statement or operand.
    pending: Option<SyntaxError>,
}

/// Compiles a chunk. `name` is the chunk name as given to `load` (with its
/// `@` or `=` prefix, if any).
/// Compiles a chunk. `depth` is how deep the caller already is in nested
/// calls from built-ins: the reference counts syntax levels on the same
/// counter, so a chunk compiled by `loadstring` inside a `pcall` may nest
/// less than one compiled at the top.
pub(crate) fn compile(src: &[u8], name: &[u8], strs: &mut StrPool, depth: u32) -> Result<Arc<Proto>, Vec<u8>> {
    let source = strs.intern(name);
    let lx = Lexer::new(src, source, strs);
    let mut p = Parser { lx, fs: Vec::new(), nccalls: depth, pending: None };
    match p.main() {
        Ok(proto) => Ok(proto),
        Err(e) => Err(e.0),
    }
}

impl<'a> Parser<'a> {
    #[inline]
    fn f(&mut self) -> &mut FuncState {
        self.fs.last_mut().expect("a function is open")
    }

    #[inline]
    fn fr(&self) -> &FuncState {
        self.fs.last().expect("a function is open")
    }

    fn main(&mut self) -> PResult<Arc<Proto>> {
        self.fs.push(FuncState::new());
        self.f().is_vararg = VARARG_ISVARARG;
        self.lx.next()?;
        self.chunk()?;
        if self.lx.t != Tok::Eos {
            return Err(self.error_expected(Tok::Eos));
        }
        let p = self.close_func();
        self.check_pending()?;
        Ok(Arc::new(p))
    }

    fn check_pending(&mut self) -> PResult<()> {
        match self.pending.take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn defer_error(&mut self, e: SyntaxError) {
        if self.pending.is_none() {
            self.pending = Some(e);
        }
    }

    fn close_func(&mut self) -> Proto {
        self.removevars(0);
        self.ret(0, 0);
        let fs = self.fs.pop().expect("a function is open");
        Proto {
            code: fs.code,
            k: fs.k,
            p: fs.p,
            lineinfo: fs.lineinfo,
            locvars: fs.locvars,
            nups: fs.upvalue_names.len() as u8,
            upvalues: fs.upvalue_names,
            source: self.lx.source,
            linedefined: fs.linedefined,
            lastlinedefined: fs.lastlinedefined,
            numparams: fs.numparams,
            is_vararg: fs.is_vararg,
            maxstacksize: fs.maxstacksize,
            gc_epoch: AtomicU32::new(0),
        }
    }

    // ----- errors and token helpers -----

    fn error_expected(&self, t: Tok) -> SyntaxError {
        self.lx.syntax_error(&format!("'{}' expected", tok2str(t)))
    }

    fn errorlimit(&mut self, limit: usize, what: &str) -> SyntaxError {
        let line = self.fr().linedefined;
        let msg = if line == 0 {
            format!("main function has more than {} {}", limit, what)
        } else {
            format!("function at line {} has more than {} {}", line, limit, what)
        };
        self.lx.plain_error(&msg)
    }

    fn testnext(&mut self, t: Tok) -> PResult<bool> {
        if self.lx.t == t {
            self.lx.next()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn check(&self, t: Tok) -> PResult<()> {
        if self.lx.t != t {
            return Err(self.error_expected(t));
        }
        Ok(())
    }

    fn checknext(&mut self, t: Tok) -> PResult<()> {
        self.check(t)?;
        self.lx.next()
    }

    fn check_match(&mut self, what: Tok, who: Tok, wher: i32) -> PResult<()> {
        if !self.testnext(what)? {
            if wher == self.lx.line {
                return Err(self.error_expected(what));
            }
            return Err(self.lx.syntax_error(&format!(
                "'{}' expected (to close '{}' at line {})",
                tok2str(what),
                tok2str(who),
                wher
            )));
        }
        Ok(())
    }

    fn str_checkname(&mut self) -> PResult<LStr> {
        match self.lx.t {
            Tok::Name(s) => {
                self.lx.next()?;
                Ok(s)
            }
            _ => Err(self.error_expected(Tok::Name(self.lx.source))),
        }
    }

    fn enterlevel(&mut self) -> PResult<()> {
        self.nccalls += 1;
        if self.nccalls > MAXCCALLS {
            return Err(self.lx.plain_error("chunk has too many syntax levels"));
        }
        Ok(())
    }

    fn leavelevel(&mut self) {
        self.nccalls -= 1;
    }

    // ----- code generation -----

    fn code(&mut self, i: u32, line: i32) -> i32 {
        self.dischargejpc();
        let fs = self.f();
        fs.code.push(i);
        fs.lineinfo.push(line);
        fs.pc() - 1
    }

    fn code_abc(&mut self, o: u32, a: i32, b: i32, c: i32) -> i32 {
        let line = self.lx.lastline;
        self.code(abc(o, a as u32, b as u32, c as u32), line)
    }

    fn code_abx(&mut self, o: u32, a: i32, bx: u32) -> i32 {
        let line = self.lx.lastline;
        self.code(abx(o, a as u32, bx), line)
    }

    fn code_asbx(&mut self, o: u32, a: i32, s: i32) -> i32 {
        self.code_abx(o, a, (s + MAXARG_SBX) as u32)
    }

    fn fixline(&mut self, line: i32) {
        let fs = self.f();
        let n = fs.lineinfo.len();
        fs.lineinfo[n - 1] = line;
    }

    fn nil(&mut self, from: i32, n: i32) {
        let fs = self.f();
        if fs.pc() > fs.lasttarget {
            if fs.pc() == 0 {
                if from >= fs.nactvar as i32 {
                    return;
                }
            } else {
                let last = fs.code.len() - 1;
                let prev = fs.code[last];
                if op(prev) == OP_LOADNIL {
                    let pfrom = a(prev) as i32;
                    let pto = b(prev) as i32;
                    if pfrom <= from && from <= pto + 1 {
                        if from + n - 1 > pto {
                            set_b(&mut fs.code[last], (from + n - 1) as u32);
                        }
                        return;
                    }
                }
            }
        }
        self.code_abc(OP_LOADNIL, from, from + n - 1, 0);
    }

    fn jump(&mut self) -> i32 {
        let jpc = self.f().jpc;
        self.f().jpc = NO_JUMP;
        let mut j = self.code_asbx(OP_JMP, 0, NO_JUMP);
        self.concat(&mut j, jpc);
        j
    }

    fn ret(&mut self, first: i32, nret: i32) {
        self.code_abc(OP_RETURN, first, nret + 1, 0);
    }

    fn condjump(&mut self, o: u32, a: i32, b: i32, c: i32) -> i32 {
        self.code_abc(o, a, b, c);
        self.jump()
    }

    fn fixjump(&mut self, pc: i32, dest: i32) {
        let offset = dest - (pc + 1);
        if offset.abs() > MAXARG_SBX {
            let e = self.lx.syntax_error("control structure too long");
            self.defer_error(e);
            return;
        }
        set_sbx(&mut self.f().code[pc as usize], offset);
    }

    fn getlabel(&mut self) -> i32 {
        let fs = self.f();
        fs.lasttarget = fs.pc();
        fs.pc()
    }

    fn getjump(&self, pc: i32) -> i32 {
        let offset = sbx(self.fr().code[pc as usize]);
        if offset == NO_JUMP {
            NO_JUMP
        } else {
            pc + 1 + offset
        }
    }

    /// The pc of the instruction that decides the jump at `pc`.
    fn jumpcontrol(&self, pc: i32) -> usize {
        let code = &self.fr().code;
        if pc >= 1 && is_test(op(code[pc as usize - 1])) {
            pc as usize - 1
        } else {
            pc as usize
        }
    }

    fn need_value(&self, mut list: i32) -> bool {
        while list != NO_JUMP {
            let i = self.fr().code[self.jumpcontrol(list)];
            if op(i) != OP_TESTSET {
                return true;
            }
            list = self.getjump(list);
        }
        false
    }

    fn patchtestreg(&mut self, node: i32, reg: u32) -> bool {
        let ctl = self.jumpcontrol(node);
        let i = &mut self.f().code[ctl];
        if op(*i) != OP_TESTSET {
            return false;
        }
        if reg != NO_REG && reg as usize != b(*i) {
            set_a(i, reg);
        } else {
            *i = abc(OP_TEST, b(*i) as u32, 0, c(*i) as u32);
        }
        true
    }

    fn removevalues(&mut self, mut list: i32) {
        while list != NO_JUMP {
            self.patchtestreg(list, NO_REG);
            list = self.getjump(list);
        }
    }

    fn patchlistaux(&mut self, mut list: i32, vtarget: i32, reg: u32, dtarget: i32) {
        while list != NO_JUMP {
            let next = self.getjump(list);
            if self.patchtestreg(list, reg) {
                self.fixjump(list, vtarget);
            } else {
                self.fixjump(list, dtarget);
            }
            list = next;
        }
    }

    fn dischargejpc(&mut self) {
        let jpc = self.fr().jpc;
        let pc = self.fr().pc();
        self.patchlistaux(jpc, pc, NO_REG, pc);
        self.f().jpc = NO_JUMP;
    }

    fn patchlist(&mut self, list: i32, target: i32) {
        if target == self.fr().pc() {
            self.patchtohere(list);
        } else {
            self.patchlistaux(list, target, NO_REG, target);
        }
    }

    fn patchtohere(&mut self, list: i32) {
        self.getlabel();
        let mut jpc = self.fr().jpc;
        self.concat(&mut jpc, list);
        self.f().jpc = jpc;
    }

    fn concat(&mut self, l1: &mut i32, l2: i32) {
        if l2 == NO_JUMP {
            return;
        }
        if *l1 == NO_JUMP {
            *l1 = l2;
        } else {
            let mut list = *l1;
            loop {
                let next = self.getjump(list);
                if next == NO_JUMP {
                    break;
                }
                list = next;
            }
            self.fixjump(list, l2);
        }
    }

    fn checkstack(&mut self, n: i32) {
        let newstack = self.fr().freereg + n;
        if newstack > self.fr().maxstacksize as i32 {
            if newstack >= MAXSTACK {
                let e = self.lx.syntax_error("function or expression too complex");
                self.defer_error(e);
                return;
            }
            self.f().maxstacksize = newstack as u8;
        }
    }

    fn reserveregs(&mut self, n: i32) {
        self.checkstack(n);
        self.f().freereg += n;
    }

    fn freereg(&mut self, reg: i32) {
        let fs = self.f();
        if !isk(reg as usize) && reg >= fs.nactvar as i32 {
            fs.freereg -= 1;
        }
    }

    fn freeexp(&mut self, e: &Exp) {
        if e.k == K::NonReloc {
            self.freereg(e.info);
        }
    }

    fn addk(&mut self, key: ConstKey, v: Value) -> i32 {
        if let Some(&i) = self.fr().kmap.get(&key) {
            return i;
        }
        let n = self.fr().k.len();
        if n as u32 >= MAXARG_BX {
            let e = self.lx.syntax_error("constant table overflow");
            self.defer_error(e);
            return 0;
        }
        let fs = self.f();
        fs.kmap.insert(key, n as i32);
        fs.k.push(v);
        n as i32
    }

    fn string_k(&mut self, s: LStr) -> i32 {
        self.addk(ConstKey::Str(s.id), Value::Str(s))
    }

    fn number_k(&mut self, n: f64) -> i32 {
        // 0 and -0 are one key: whichever a function mentions first is the
        // constant both get.
        let bits = if n == 0.0 { 0 } else { n.to_bits() };
        self.addk(ConstKey::Num(bits), Value::Num(n))
    }

    fn bool_k(&mut self, b: bool) -> i32 {
        self.addk(ConstKey::Bool(b), Value::Bool(b))
    }

    fn nil_k(&mut self) -> i32 {
        self.addk(ConstKey::Nil, Value::Nil)
    }

    fn setreturns(&mut self, e: &mut Exp, nresults: i32) {
        if e.k == K::Call {
            set_c(&mut self.f().code[e.info as usize], (nresults + 1) as u32);
        } else if e.k == K::Vararg {
            let reg = self.fr().freereg as u32;
            let i = &mut self.f().code[e.info as usize];
            set_b(i, (nresults + 1) as u32);
            set_a(i, reg);
            self.reserveregs(1);
        }
    }

    fn setmultret(&mut self, e: &mut Exp) {
        self.setreturns(e, MULTRET);
    }

    fn setoneret(&mut self, e: &mut Exp) {
        if e.k == K::Call {
            e.k = K::NonReloc;
            e.info = a(self.fr().code[e.info as usize]) as i32;
        } else if e.k == K::Vararg {
            set_b(&mut self.f().code[e.info as usize], 2);
            e.k = K::Relocable;
        }
    }

    fn dischargevars(&mut self, e: &mut Exp) {
        match e.k {
            K::Local => e.k = K::NonReloc,
            K::Upval => {
                e.info = self.code_abc(OP_GETUPVAL, 0, e.info, 0);
                e.k = K::Relocable;
            }
            K::Global => {
                e.info = self.code_abx(OP_GETGLOBAL, 0, e.info as u32);
                e.k = K::Relocable;
            }
            K::Indexed => {
                self.freereg(e.aux);
                self.freereg(e.info);
                e.info = self.code_abc(OP_GETTABLE, 0, e.info, e.aux);
                e.k = K::Relocable;
            }
            K::Vararg | K::Call => self.setoneret(e),
            _ => {}
        }
    }

    fn code_label(&mut self, a: i32, b: i32, jump: i32) -> i32 {
        self.getlabel();
        self.code_abc(OP_LOADBOOL, a, b, jump)
    }

    fn discharge2reg(&mut self, e: &mut Exp, reg: i32) {
        self.dischargevars(e);
        match e.k {
            K::Nil => self.nil(reg, 1),
            K::False | K::True => {
                self.code_abc(OP_LOADBOOL, reg, (e.k == K::True) as i32, 0);
            }
            K::Const => {
                self.code_abx(OP_LOADK, reg, e.info as u32);
            }
            K::Num => {
                let k = self.number_k(e.nval);
                self.code_abx(OP_LOADK, reg, k as u32);
            }
            K::Relocable => {
                set_a(&mut self.f().code[e.info as usize], reg as u32);
            }
            K::NonReloc => {
                if reg != e.info {
                    self.code_abc(OP_MOVE, reg, e.info, 0);
                }
            }
            _ => return,
        }
        e.info = reg;
        e.k = K::NonReloc;
    }

    fn discharge2anyreg(&mut self, e: &mut Exp) {
        if e.k != K::NonReloc {
            self.reserveregs(1);
            let r = self.fr().freereg - 1;
            self.discharge2reg(e, r);
        }
    }

    fn exp2reg(&mut self, e: &mut Exp, reg: i32) {
        self.discharge2reg(e, reg);
        if e.k == K::Jmp {
            let mut t = e.t;
            self.concat(&mut t, e.info);
            e.t = t;
        }
        if e.has_jumps() {
            let mut p_f = NO_JUMP;
            let mut p_t = NO_JUMP;
            if self.need_value(e.t) || self.need_value(e.f) {
                let fj = if e.k == K::Jmp { NO_JUMP } else { self.jump() };
                p_f = self.code_label(reg, 0, 1);
                p_t = self.code_label(reg, 1, 0);
                self.patchtohere(fj);
            }
            let fin = self.getlabel();
            self.patchlistaux(e.f, fin, reg as u32, p_f);
            self.patchlistaux(e.t, fin, reg as u32, p_t);
        }
        e.f = NO_JUMP;
        e.t = NO_JUMP;
        e.info = reg;
        e.k = K::NonReloc;
    }

    fn exp2nextreg(&mut self, e: &mut Exp) {
        self.dischargevars(e);
        self.freeexp(e);
        self.reserveregs(1);
        let r = self.fr().freereg - 1;
        self.exp2reg(e, r);
    }

    fn exp2anyreg(&mut self, e: &mut Exp) -> i32 {
        self.dischargevars(e);
        if e.k == K::NonReloc {
            if !e.has_jumps() {
                return e.info;
            }
            if e.info >= self.fr().nactvar as i32 {
                self.exp2reg(e, e.info);
                return e.info;
            }
        }
        self.exp2nextreg(e);
        e.info
    }

    fn exp2val(&mut self, e: &mut Exp) {
        if e.has_jumps() {
            self.exp2anyreg(e);
        } else {
            self.dischargevars(e);
        }
    }

    fn exp2rk(&mut self, e: &mut Exp) -> i32 {
        self.exp2val(e);
        match e.k {
            K::Num | K::True | K::False | K::Nil => {
                if self.fr().k.len() as u32 <= MAXINDEXRK {
                    e.info = match e.k {
                        K::Nil => self.nil_k(),
                        K::Num => self.number_k(e.nval),
                        _ => self.bool_k(e.k == K::True),
                    };
                    e.k = K::Const;
                    return e.info | BITRK as i32;
                }
            }
            K::Const if e.info as u32 <= MAXINDEXRK => {
                return e.info | BITRK as i32;
            }
            _ => {}
        }
        self.exp2anyreg(e)
    }

    fn storevar(&mut self, var: &Exp, ex: &mut Exp) {
        match var.k {
            K::Local => {
                self.freeexp(ex);
                self.exp2reg(ex, var.info);
                return;
            }
            K::Upval => {
                let e = self.exp2anyreg(ex);
                self.code_abc(OP_SETUPVAL, e, var.info, 0);
            }
            K::Global => {
                let e = self.exp2anyreg(ex);
                self.code_abx(OP_SETGLOBAL, e, var.info as u32);
            }
            K::Indexed => {
                let e = self.exp2rk(ex);
                self.code_abc(OP_SETTABLE, var.info, var.aux, e);
            }
            _ => {}
        }
        self.freeexp(ex);
    }

    fn self_(&mut self, e: &mut Exp, key: &mut Exp) {
        self.exp2anyreg(e);
        self.freeexp(e);
        let func = self.fr().freereg;
        self.reserveregs(2);
        let k = self.exp2rk(key);
        self.code_abc(OP_SELF, func, e.info, k);
        self.freeexp(key);
        e.info = func;
        e.k = K::NonReloc;
    }

    fn invertjump(&mut self, e: &Exp) {
        let ctl = self.jumpcontrol(e.info);
        let i = &mut self.f().code[ctl];
        let na = (a(*i) == 0) as u32;
        set_a(i, na);
    }

    fn jumponcond(&mut self, e: &mut Exp, cond: bool) -> i32 {
        if e.k == K::Relocable {
            let ie = self.fr().code[e.info as usize];
            if op(ie) == OP_NOT {
                // Drop the NOT and test the operand the other way round.
                let fs = self.f();
                fs.code.pop();
                fs.lineinfo.pop();
                return self.condjump(OP_TEST, b(ie) as i32, 0, !cond as i32);
            }
        }
        self.discharge2anyreg(e);
        self.freeexp(e);
        self.condjump(OP_TESTSET, NO_REG as i32, e.info, cond as i32)
    }

    fn goiftrue(&mut self, e: &mut Exp) {
        self.dischargevars(e);
        // A constant `false` gets no jump of its own: Lua 5.1.5 dropped it
        // (5.1.4 compiled `((1 or false) and true) or false` to 1).
        let pc = match e.k {
            K::Const | K::Num | K::True => NO_JUMP,
            K::Jmp => {
                self.invertjump(e);
                e.info
            }
            _ => self.jumponcond(e, false),
        };
        let mut f = e.f;
        self.concat(&mut f, pc);
        e.f = f;
        self.patchtohere(e.t);
        e.t = NO_JUMP;
    }

    fn goiffalse(&mut self, e: &mut Exp) {
        self.dischargevars(e);
        let pc = match e.k {
            K::Nil | K::False => NO_JUMP,
            K::Jmp => e.info,
            _ => self.jumponcond(e, true),
        };
        let mut t = e.t;
        self.concat(&mut t, pc);
        e.t = t;
        self.patchtohere(e.f);
        e.f = NO_JUMP;
    }

    fn codenot(&mut self, e: &mut Exp) {
        self.dischargevars(e);
        match e.k {
            K::Nil | K::False => e.k = K::True,
            K::Const | K::Num | K::True => e.k = K::False,
            K::Jmp => self.invertjump(e),
            K::Relocable | K::NonReloc => {
                self.discharge2anyreg(e);
                self.freeexp(e);
                e.info = self.code_abc(OP_NOT, 0, e.info, 0);
                e.k = K::Relocable;
            }
            _ => {}
        }
        std::mem::swap(&mut e.f, &mut e.t);
        self.removevalues(e.f);
        self.removevalues(e.t);
    }

    fn indexed(&mut self, t: &mut Exp, k: &mut Exp) {
        t.aux = self.exp2rk(k);
        t.k = K::Indexed;
    }

    fn constfolding(o: u32, e1: &mut Exp, e2: &Exp) -> bool {
        if !e1.is_numeral() || !e2.is_numeral() {
            return false;
        }
        let v1 = e1.nval;
        let v2 = e2.nval;
        let r = match o {
            OP_ADD => v1 + v2,
            OP_SUB => v1 - v2,
            OP_MUL => v1 * v2,
            OP_DIV => {
                if v2 == 0.0 {
                    return false;
                }
                v1 / v2
            }
            OP_MOD => {
                if v2 == 0.0 {
                    return false;
                }
                super::number::nummod(v1, v2)
            }
            OP_POW => v1.powf(v2),
            OP_UNM => -v1,
            _ => return false,
        };
        if r.is_nan() {
            return false;
        }
        e1.nval = r;
        true
    }

    fn codearith(&mut self, o: u32, e1: &mut Exp, e2: &mut Exp) {
        if Self::constfolding(o, e1, e2) {
            return;
        }
        let o2 = if o != OP_UNM && o != OP_LEN { self.exp2rk(e2) } else { 0 };
        let o1 = self.exp2rk(e1);
        if o1 > o2 {
            self.freeexp(e1);
            self.freeexp(e2);
        } else {
            self.freeexp(e2);
            self.freeexp(e1);
        }
        e1.info = self.code_abc(o, 0, o1, o2);
        e1.k = K::Relocable;
    }

    fn codecomp(&mut self, o: u32, cond: bool, e1: &mut Exp, e2: &mut Exp) {
        let mut o1 = self.exp2rk(e1);
        let mut o2 = self.exp2rk(e2);
        self.freeexp(e2);
        self.freeexp(e1);
        let mut cond = cond;
        if !cond && o != OP_EQ {
            // `a > b` is compiled as `b < a`.
            std::mem::swap(&mut o1, &mut o2);
            cond = true;
        }
        e1.info = self.condjump(o, cond as i32, o1, o2);
        e1.k = K::Jmp;
    }

    fn prefix(&mut self, o: UnOp, e: &mut Exp) {
        let mut e2 = Exp::new(K::Num, 0);
        match o {
            UnOp::Minus => {
                if !e.is_numeral() {
                    self.exp2anyreg(e);
                }
                self.codearith(OP_UNM, e, &mut e2);
            }
            UnOp::Not => self.codenot(e),
            UnOp::Len => {
                self.exp2anyreg(e);
                self.codearith(OP_LEN, e, &mut e2);
            }
        }
    }

    fn infix(&mut self, o: BinOp, v: &mut Exp) {
        match o {
            BinOp::And => self.goiftrue(v),
            BinOp::Or => self.goiffalse(v),
            BinOp::Concat => self.exp2nextreg(v),
            BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod | BinOp::Pow => {
                if !v.is_numeral() {
                    self.exp2rk(v);
                }
            }
            _ => {
                self.exp2rk(v);
            }
        }
    }

    fn posfix(&mut self, o: BinOp, e1: &mut Exp, e2: &mut Exp) {
        match o {
            BinOp::And => {
                self.dischargevars(e2);
                let mut f = e2.f;
                self.concat(&mut f, e1.f);
                e2.f = f;
                *e1 = *e2;
            }
            BinOp::Or => {
                self.dischargevars(e2);
                let mut t = e2.t;
                self.concat(&mut t, e1.t);
                e2.t = t;
                *e1 = *e2;
            }
            BinOp::Concat => {
                self.exp2val(e2);
                if e2.k == K::Relocable && op(self.fr().code[e2.info as usize]) == OP_CONCAT {
                    self.freeexp(e1);
                    set_b(&mut self.f().code[e2.info as usize], e1.info as u32);
                    e1.k = K::Relocable;
                    e1.info = e2.info;
                } else {
                    self.exp2nextreg(e2);
                    self.codearith(OP_CONCAT, e1, e2);
                }
            }
            BinOp::Add => self.codearith(OP_ADD, e1, e2),
            BinOp::Sub => self.codearith(OP_SUB, e1, e2),
            BinOp::Mul => self.codearith(OP_MUL, e1, e2),
            BinOp::Div => self.codearith(OP_DIV, e1, e2),
            BinOp::Mod => self.codearith(OP_MOD, e1, e2),
            BinOp::Pow => self.codearith(OP_POW, e1, e2),
            BinOp::Eq => self.codecomp(OP_EQ, true, e1, e2),
            BinOp::Ne => self.codecomp(OP_EQ, false, e1, e2),
            BinOp::Lt => self.codecomp(OP_LT, true, e1, e2),
            BinOp::Le => self.codecomp(OP_LE, true, e1, e2),
            BinOp::Gt => self.codecomp(OP_LT, false, e1, e2),
            BinOp::Ge => self.codecomp(OP_LE, false, e1, e2),
        }
    }

    fn setlist(&mut self, base: i32, nelems: i32, tostore: i32) {
        let c = (nelems - 1) / FIELDS_PER_FLUSH as i32 + 1;
        let b = if tostore == MULTRET { 0 } else { tostore };
        if c as u32 <= MAXARG_C {
            self.code_abc(OP_SETLIST, base, b, c);
        } else {
            // The batch number does not fit: it goes in the next word.
            self.code_abc(OP_SETLIST, base, b, 0);
            let line = self.lx.lastline;
            self.code(c as u32, line);
        }
        self.f().freereg = base + 1;
    }

    // ----- variables and scopes -----

    fn new_localvar(&mut self, name: LStr, n: usize) -> PResult<()> {
        let nact = self.fr().nactvar;
        if nact + n + 1 > MAXVARS {
            return Err(self.errorlimit(MAXVARS, "local variables"));
        }
        let fs = self.f();
        fs.locvars.push(LocVar { name, startpc: 0, endpc: 0 });
        let idx = (fs.locvars.len() - 1) as u16;
        if fs.actvar.len() <= nact + n {
            fs.actvar.resize(nact + n + 1, 0);
        }
        fs.actvar[nact + n] = idx;
        Ok(())
    }

    fn new_localvar_lit(&mut self, name: &str, n: usize) -> PResult<()> {
        let s = self.lx.strs.intern(name.as_bytes());
        self.new_localvar(s, n)
    }

    fn adjustlocalvars(&mut self, nvars: usize) {
        let fs = self.f();
        fs.nactvar += nvars;
        let pc = fs.pc();
        for i in 0..nvars {
            let idx = fs.actvar[fs.nactvar - nvars + i] as usize;
            fs.locvars[idx].startpc = pc;
        }
    }

    fn removevars(&mut self, tolevel: usize) {
        let fs = self.f();
        let pc = fs.pc();
        while fs.nactvar > tolevel {
            fs.nactvar -= 1;
            let idx = fs.actvar[fs.nactvar] as usize;
            fs.locvars[idx].endpc = pc;
        }
        fs.actvar.truncate(tolevel);
    }

    fn searchvar(fs: &FuncState, name: LStr) -> Option<usize> {
        (0..fs.nactvar).rev().find(|&i| fs.locvars[fs.actvar[i] as usize].name == name)
    }

    fn indexupvalue(&mut self, level: usize, name: LStr, k: K, info: i32) -> PResult<i32> {
        let fs = &self.fs[level];
        for (i, u) in fs.upvalues.iter().enumerate() {
            if u.0 == k && u.1 == info {
                return Ok(i as i32);
            }
        }
        if fs.upvalues.len() + 1 > MAXUPVALUES {
            let line = fs.linedefined;
            let msg = if line == 0 {
                format!("main function has more than {} upvalues", MAXUPVALUES)
            } else {
                format!("function at line {} has more than {} upvalues", line, MAXUPVALUES)
            };
            return Err(self.lx.plain_error(&msg));
        }
        let fs = &mut self.fs[level];
        fs.upvalue_names.push(name);
        fs.upvalues.push((k, info));
        Ok((fs.upvalues.len() - 1) as i32)
    }

    /// Resolves `name` in the function at `level`. Returns the kind and
    /// info; `Global` carries no info yet.
    fn singlevaraux(&mut self, level: Option<usize>, name: LStr, base: bool) -> PResult<(K, i32)> {
        let level = match level {
            None => return Ok((K::Global, NO_REG as i32)),
            Some(l) => l,
        };
        if let Some(v) = Self::searchvar(&self.fs[level], name) {
            if !base {
                // The local is captured: its block must close it on exit.
                let fs = &mut self.fs[level];
                if let Some(bl) = fs.blocks.iter_mut().rev().find(|b| b.nactvar <= v) {
                    bl.upval = true;
                }
            }
            return Ok((K::Local, v as i32));
        }
        let prev = if level == 0 { None } else { Some(level - 1) };
        let (k, info) = self.singlevaraux(prev, name, false)?;
        if k == K::Global {
            return Ok((K::Global, NO_REG as i32));
        }
        let idx = self.indexupvalue(level, name, k, info)?;
        Ok((K::Upval, idx))
    }

    fn singlevar(&mut self) -> PResult<Exp> {
        let name = self.str_checkname()?;
        let level = self.fs.len() - 1;
        let (k, info) = self.singlevaraux(Some(level), name, true)?;
        if k == K::Global {
            let c = self.string_k(name);
            Ok(Exp::new(K::Global, c))
        } else {
            Ok(Exp::new(k, info))
        }
    }

    fn enterblock(&mut self, breakable: bool) {
        let fs = self.f();
        let nactvar = fs.nactvar;
        fs.blocks.push(Block { breaklist: NO_JUMP, nactvar, upval: false, breakable });
    }

    fn leaveblock(&mut self) {
        let bl = self.f().blocks.pop().expect("a block is open");
        self.removevars(bl.nactvar);
        if bl.upval {
            self.code_abc(OP_CLOSE, bl.nactvar as i32, 0, 0);
        }
        let fs = self.f();
        fs.freereg = fs.nactvar as i32;
        self.patchtohere(bl.breaklist);
    }

    // ----- expressions -----

    fn codestring(&mut self, s: LStr) -> Exp {
        let k = self.string_k(s);
        Exp::new(K::Const, k)
    }

    fn checkname(&mut self) -> PResult<Exp> {
        let s = self.str_checkname()?;
        Ok(self.codestring(s))
    }

    fn field(&mut self, v: &mut Exp) -> PResult<()> {
        self.exp2anyreg(v);
        self.lx.next()?;
        let mut key = self.checkname()?;
        self.indexed(v, &mut key);
        Ok(())
    }

    fn yindex(&mut self) -> PResult<Exp> {
        self.lx.next()?;
        let mut v = self.expr()?;
        self.exp2val(&mut v);
        self.checknext(Tok::Ch(b']'))?;
        Ok(v)
    }

    fn constructor(&mut self) -> PResult<Exp> {
        let line = self.lx.line;
        let pc = self.code_abc(OP_NEWTABLE, 0, 0, 0);
        let mut na = 0i32;
        let mut nh = 0i32;
        let mut tostore = 0i32;
        let mut t = Exp::new(K::Relocable, pc);
        let mut v = Exp::new(K::Void, 0);
        self.exp2nextreg(&mut t);
        self.checknext(Tok::Ch(b'{'))?;
        loop {
            if self.lx.t == Tok::Ch(b'}') {
                break;
            }
            // Close the pending list item.
            if v.k != K::Void {
                self.exp2nextreg(&mut v);
                v.k = K::Void;
                if tostore == FIELDS_PER_FLUSH as i32 {
                    self.setlist(t.info, na, tostore);
                    tostore = 0;
                }
            }
            let is_rec = match self.lx.t {
                Tok::Name(_) => self.lx.lookahead()? == Tok::Ch(b'='),
                Tok::Ch(b'[') => true,
                _ => false,
            };
            if is_rec {
                let reg = self.fr().freereg;
                let mut key = if let Tok::Name(_) = self.lx.t { self.checkname()? } else { self.yindex()? };
                nh += 1;
                self.checknext(Tok::Ch(b'='))?;
                let rkkey = self.exp2rk(&mut key);
                let mut val = self.expr()?;
                let rkval = self.exp2rk(&mut val);
                self.code_abc(OP_SETTABLE, t.info, rkkey, rkval);
                self.f().freereg = reg;
            } else {
                v = self.expr()?;
                na += 1;
                tostore += 1;
            }
            if !(self.testnext(Tok::Ch(b','))? || self.testnext(Tok::Ch(b';'))?) {
                break;
            }
        }
        self.check_match(Tok::Ch(b'}'), Tok::Ch(b'{'), line)?;
        if tostore != 0 {
            if has_multret(v.k) {
                self.setmultret(&mut v);
                self.setlist(t.info, na, MULTRET);
                na -= 1;
            } else {
                if v.k != K::Void {
                    self.exp2nextreg(&mut v);
                }
                self.setlist(t.info, na, tostore);
            }
        }
        let i = &mut self.f().code[pc as usize];
        set_b(i, int2fb(na as u32));
        set_c(i, int2fb(nh as u32));
        Ok(t)
    }

    fn parlist(&mut self) -> PResult<()> {
        let mut nparams = 0usize;
        self.f().is_vararg = 0;
        if self.lx.t != Tok::Ch(b')') {
            loop {
                match self.lx.t {
                    Tok::Name(_) => {
                        let n = self.str_checkname()?;
                        self.new_localvar(n, nparams)?;
                        nparams += 1;
                    }
                    Tok::Dots => {
                        self.lx.next()?;
                        // The old-style `arg` table is still on here.
                        self.new_localvar_lit("arg", nparams)?;
                        nparams += 1;
                        self.f().is_vararg = VARARG_HASARG | VARARG_NEEDSARG | VARARG_ISVARARG;
                    }
                    _ => return Err(self.lx.syntax_error("<name> or '...' expected")),
                }
                if self.fr().is_vararg != 0 || !self.testnext(Tok::Ch(b','))? {
                    break;
                }
            }
        }
        self.adjustlocalvars(nparams);
        let fs = self.f();
        fs.numparams = (fs.nactvar - (fs.is_vararg & VARARG_HASARG) as usize) as u8;
        let n = fs.nactvar as i32;
        self.reserveregs(n);
        Ok(())
    }

    fn body(&mut self, needself: bool, line: i32) -> PResult<Exp> {
        self.fs.push(FuncState::new());
        self.f().linedefined = line;
        self.checknext(Tok::Ch(b'('))?;
        if needself {
            self.new_localvar_lit("self", 0)?;
            self.adjustlocalvars(1);
        }
        self.parlist()?;
        self.checknext(Tok::Ch(b')'))?;
        self.chunk()?;
        self.f().lastlinedefined = self.lx.line;
        self.check_match(Tok::End, Tok::Function, line)?;
        let upvalues = self.fr().upvalues.clone();
        let proto = self.close_func();
        let fs = self.f();
        fs.p.push(Arc::new(proto));
        let np = fs.p.len() as u32 - 1;
        if np > MAXARG_BX {
            let e = self.lx.syntax_error("constant table overflow");
            self.defer_error(e);
        }
        let pc = self.code_abx(OP_CLOSURE, 0, np);
        let v = Exp::new(K::Relocable, pc);
        for (k, info) in upvalues {
            let o = if k == K::Local { OP_MOVE } else { OP_GETUPVAL };
            self.code_abc(o, 0, info, 0);
        }
        Ok(v)
    }

    fn explist1(&mut self) -> PResult<(i32, Exp)> {
        let mut n = 1;
        let mut v = self.expr()?;
        while self.testnext(Tok::Ch(b','))? {
            self.exp2nextreg(&mut v);
            v = self.expr()?;
            n += 1;
        }
        Ok((n, v))
    }

    fn funcargs(&mut self, f: &mut Exp) -> PResult<()> {
        let line = self.lx.line;
        let mut args;
        match self.lx.t {
            Tok::Ch(b'(') => {
                if line != self.lx.lastline {
                    return Err(self.lx.syntax_error("ambiguous syntax (function call x new statement)"));
                }
                self.lx.next()?;
                if self.lx.t == Tok::Ch(b')') {
                    args = Exp::new(K::Void, 0);
                } else {
                    args = self.explist1()?.1;
                    self.setmultret(&mut args);
                }
                self.check_match(Tok::Ch(b')'), Tok::Ch(b'('), line)?;
            }
            Tok::Ch(b'{') => {
                args = self.constructor()?;
            }
            Tok::Str(s) => {
                args = self.codestring(s);
                self.lx.next()?;
            }
            _ => return Err(self.lx.syntax_error("function arguments expected")),
        }
        let base = f.info;
        let nparams = if has_multret(args.k) {
            MULTRET
        } else {
            if args.k != K::Void {
                self.exp2nextreg(&mut args);
            }
            self.fr().freereg - (base + 1)
        };
        let pc = self.code_abc(OP_CALL, base, nparams + 1, 2);
        *f = Exp::new(K::Call, pc);
        self.fixline(line);
        self.f().freereg = base + 1;
        Ok(())
    }

    fn prefixexp(&mut self) -> PResult<Exp> {
        match self.lx.t {
            Tok::Name(_) => self.singlevar(),
            Tok::Ch(b'(') => {
                let line = self.lx.line;
                self.lx.next()?;
                let mut v = self.expr()?;
                self.check_match(Tok::Ch(b')'), Tok::Ch(b'('), line)?;
                self.dischargevars(&mut v);
                Ok(v)
            }
            _ => Err(self.lx.syntax_error("unexpected symbol")),
        }
    }

    fn primaryexp(&mut self) -> PResult<Exp> {
        let mut v = self.prefixexp()?;
        loop {
            match self.lx.t {
                Tok::Ch(b'.') => self.field(&mut v)?,
                Tok::Ch(b'[') => {
                    self.exp2anyreg(&mut v);
                    let mut key = self.yindex()?;
                    self.indexed(&mut v, &mut key);
                }
                Tok::Ch(b':') => {
                    self.lx.next()?;
                    let mut key = self.checkname()?;
                    self.self_(&mut v, &mut key);
                    self.funcargs(&mut v)?;
                }
                Tok::Ch(b'(') | Tok::Str(_) | Tok::Ch(b'{') => {
                    self.exp2nextreg(&mut v);
                    self.funcargs(&mut v)?;
                }
                _ => return Ok(v),
            }
            self.check_pending()?;
        }
    }

    fn simpleexp(&mut self) -> PResult<Exp> {
        let v = match self.lx.t {
            Tok::Number(n) => {
                let mut e = Exp::new(K::Num, 0);
                e.nval = n;
                e
            }
            Tok::Str(s) => self.codestring(s),
            Tok::Nil => Exp::new(K::Nil, 0),
            Tok::True => Exp::new(K::True, 0),
            Tok::False => Exp::new(K::False, 0),
            Tok::Dots => {
                if self.fr().is_vararg == 0 {
                    return Err(self.lx.syntax_error("cannot use '...' outside a vararg function"));
                }
                self.f().is_vararg &= !VARARG_NEEDSARG;
                let pc = self.code_abc(OP_VARARG, 0, 1, 0);
                Exp::new(K::Vararg, pc)
            }
            Tok::Ch(b'{') => return self.constructor(),
            Tok::Function => {
                self.lx.next()?;
                let line = self.lx.line;
                return self.body(false, line);
            }
            _ => return self.primaryexp(),
        };
        self.lx.next()?;
        Ok(v)
    }

    /// Parses an expression whose operators all bind tighter than `limit`.
    /// Returns it with the first operator that does not.
    fn subexpr(&mut self, limit: u32) -> PResult<(Exp, Option<BinOp>)> {
        self.enterlevel()?;
        let uop = match self.lx.t {
            Tok::Not => Some(UnOp::Not),
            Tok::Ch(b'-') => Some(UnOp::Minus),
            Tok::Ch(b'#') => Some(UnOp::Len),
            _ => None,
        };
        let mut v = match uop {
            Some(u) => {
                self.lx.next()?;
                let mut v = self.subexpr(UNARY_PRIORITY)?.0;
                self.prefix(u, &mut v);
                v
            }
            None => self.simpleexp()?,
        };
        let mut o = binop_of(self.lx.t);
        while let Some(bop) = o {
            if priority(bop).0 <= limit {
                break;
            }
            self.lx.next()?;
            self.infix(bop, &mut v);
            let (mut v2, nextop) = self.subexpr(priority(bop).1)?;
            self.posfix(bop, &mut v, &mut v2);
            o = nextop;
        }
        self.leavelevel();
        self.check_pending()?;
        Ok((v, o))
    }

    fn expr(&mut self) -> PResult<Exp> {
        Ok(self.subexpr(0)?.0)
    }

    // ----- statements -----

    fn block_follow(t: Tok) -> bool {
        matches!(t, Tok::Else | Tok::Elseif | Tok::End | Tok::Until | Tok::Eos)
    }

    fn block(&mut self) -> PResult<()> {
        self.enterblock(false);
        self.chunk()?;
        self.leaveblock();
        Ok(())
    }

    fn check_conflict(&mut self, lhs: &mut [Exp], v: &Exp) {
        let extra = self.fr().freereg;
        let mut conflict = false;
        for lh in lhs.iter_mut() {
            if lh.k == K::Indexed {
                if lh.info == v.info {
                    conflict = true;
                    lh.info = extra;
                }
                if lh.aux == v.info {
                    conflict = true;
                    lh.aux = extra;
                }
            }
        }
        if conflict {
            self.code_abc(OP_MOVE, extra, v.info, 0);
            self.reserveregs(1);
        }
    }

    fn adjust_assign(&mut self, nvars: i32, nexps: i32, e: &mut Exp) {
        let mut extra = nvars - nexps;
        if has_multret(e.k) {
            extra += 1;
            if extra < 0 {
                extra = 0;
            }
            self.setreturns(e, extra);
            if extra > 1 {
                self.reserveregs(extra - 1);
            }
        } else {
            if e.k != K::Void {
                self.exp2nextreg(e);
            }
            if extra > 0 {
                let reg = self.fr().freereg;
                self.reserveregs(extra);
                self.nil(reg, extra);
            }
        }
    }

    fn restassign(&mut self, lhs: &mut Vec<Exp>) -> PResult<()> {
        let nvars = lhs.len() as i32;
        let last = lhs[lhs.len() - 1];
        if !(K::Local <= last.k && last.k <= K::Indexed) {
            return Err(self.lx.syntax_error("syntax error"));
        }
        if self.testnext(Tok::Ch(b','))? {
            let nv = self.primaryexp()?;
            if nv.k == K::Local {
                self.check_conflict(lhs, &nv);
            }
            let room = MAXCCALLS.saturating_sub(self.nccalls);
            if nvars as u32 > room {
                return Err(self.errorlimit(room as usize, "variables in assignment"));
            }
            lhs.push(nv);
            self.restassign(lhs)?;
            lhs.pop();
        } else {
            self.checknext(Tok::Ch(b'='))?;
            let (nexps, mut e) = self.explist1()?;
            if nexps != nvars {
                self.adjust_assign(nvars, nexps, &mut e);
                if nexps > nvars {
                    self.f().freereg -= nexps - nvars;
                }
            } else {
                self.setoneret(&mut e);
                let var = lhs[lhs.len() - 1];
                self.storevar(&var, &mut e);
                return Ok(());
            }
        }
        let mut e = Exp::new(K::NonReloc, self.fr().freereg - 1);
        let var = lhs[lhs.len() - 1];
        self.storevar(&var, &mut e);
        Ok(())
    }

    fn cond(&mut self) -> PResult<i32> {
        let mut v = self.expr()?;
        if v.k == K::Nil {
            v.k = K::False;
        }
        self.goiftrue(&mut v);
        Ok(v.f)
    }

    fn breakstat(&mut self) -> PResult<()> {
        let fs = self.fr();
        let mut upval = false;
        let mut found = None;
        for (i, bl) in fs.blocks.iter().enumerate().rev() {
            if bl.breakable {
                found = Some(i);
                break;
            }
            upval |= bl.upval;
        }
        let i = match found {
            Some(i) => i,
            None => return Err(self.lx.syntax_error("no loop to break")),
        };
        if upval {
            let n = self.fr().blocks[i].nactvar as i32;
            self.code_abc(OP_CLOSE, n, 0, 0);
        }
        let j = self.jump();
        let mut bl = self.fr().blocks[i].breaklist;
        self.concat(&mut bl, j);
        self.f().blocks[i].breaklist = bl;
        Ok(())
    }

    fn whilestat(&mut self, line: i32) -> PResult<()> {
        self.lx.next()?;
        let whileinit = self.getlabel();
        let condexit = self.cond()?;
        self.enterblock(true);
        self.checknext(Tok::Do)?;
        self.block()?;
        let j = self.jump();
        self.patchlist(j, whileinit);
        self.check_match(Tok::End, Tok::While, line)?;
        self.leaveblock();
        self.patchtohere(condexit);
        Ok(())
    }

    fn repeatstat(&mut self, line: i32) -> PResult<()> {
        let repeat_init = self.getlabel();
        self.enterblock(true);
        self.enterblock(false);
        self.lx.next()?;
        self.chunk()?;
        self.check_match(Tok::Until, Tok::Repeat, line)?;
        let condexit = self.cond()?;
        let upval = self.fr().blocks.last().map(|b| b.upval).unwrap_or(false);
        if !upval {
            self.leaveblock();
            self.patchlist(condexit, repeat_init);
        } else {
            self.breakstat()?;
            self.patchtohere(condexit);
            self.leaveblock();
            let j = self.jump();
            self.patchlist(j, repeat_init);
        }
        self.leaveblock();
        Ok(())
    }

    fn exp1(&mut self) -> PResult<()> {
        let mut e = self.expr()?;
        self.exp2nextreg(&mut e);
        Ok(())
    }

    fn forbody(&mut self, base: i32, line: i32, nvars: usize, isnum: bool) -> PResult<()> {
        self.adjustlocalvars(3);
        self.checknext(Tok::Do)?;
        let prep = if isnum { self.code_asbx(OP_FORPREP, base, NO_JUMP) } else { self.jump() };
        self.enterblock(false);
        self.adjustlocalvars(nvars);
        self.reserveregs(nvars as i32);
        self.block()?;
        self.leaveblock();
        self.patchtohere(prep);
        let endfor = if isnum {
            self.code_asbx(OP_FORLOOP, base, NO_JUMP)
        } else {
            self.code_abc(OP_TFORLOOP, base, 0, nvars as i32)
        };
        self.fixline(line);
        let j = if isnum { endfor } else { self.jump() };
        self.patchlist(j, prep + 1);
        Ok(())
    }

    fn fornum(&mut self, varname: LStr, line: i32) -> PResult<()> {
        let base = self.fr().freereg;
        self.new_localvar_lit("(for index)", 0)?;
        self.new_localvar_lit("(for limit)", 1)?;
        self.new_localvar_lit("(for step)", 2)?;
        self.new_localvar(varname, 3)?;
        self.checknext(Tok::Ch(b'='))?;
        self.exp1()?;
        self.checknext(Tok::Ch(b','))?;
        self.exp1()?;
        if self.testnext(Tok::Ch(b','))? {
            self.exp1()?;
        } else {
            let k = self.number_k(1.0);
            let r = self.fr().freereg;
            self.code_abx(OP_LOADK, r, k as u32);
            self.reserveregs(1);
        }
        self.forbody(base, line, 1, true)
    }

    fn forlist(&mut self, indexname: LStr) -> PResult<()> {
        let mut nvars = 0usize;
        let base = self.fr().freereg;
        self.new_localvar_lit("(for generator)", nvars)?;
        nvars += 1;
        self.new_localvar_lit("(for state)", nvars)?;
        nvars += 1;
        self.new_localvar_lit("(for control)", nvars)?;
        nvars += 1;
        self.new_localvar(indexname, nvars)?;
        nvars += 1;
        while self.testnext(Tok::Ch(b','))? {
            let n = self.str_checkname()?;
            self.new_localvar(n, nvars)?;
            nvars += 1;
        }
        self.checknext(Tok::In)?;
        let line = self.lx.line;
        let (n, mut e) = self.explist1()?;
        self.adjust_assign(3, n, &mut e);
        self.checkstack(3);
        self.forbody(base, line, nvars - 3, false)
    }

    fn forstat(&mut self, line: i32) -> PResult<()> {
        self.enterblock(true);
        self.lx.next()?;
        let varname = self.str_checkname()?;
        match self.lx.t {
            Tok::Ch(b'=') => self.fornum(varname, line)?,
            Tok::Ch(b',') | Tok::In => self.forlist(varname)?,
            _ => return Err(self.lx.syntax_error("'=' or 'in' expected")),
        }
        self.check_match(Tok::End, Tok::For, line)?;
        self.leaveblock();
        Ok(())
    }

    fn test_then_block(&mut self) -> PResult<i32> {
        self.lx.next()?;
        let condexit = self.cond()?;
        self.checknext(Tok::Then)?;
        self.block()?;
        Ok(condexit)
    }

    fn ifstat(&mut self, line: i32) -> PResult<()> {
        let mut escapelist = NO_JUMP;
        let mut flist = self.test_then_block()?;
        while self.lx.t == Tok::Elseif {
            let j = self.jump();
            self.concat(&mut escapelist, j);
            self.patchtohere(flist);
            flist = self.test_then_block()?;
        }
        if self.lx.t == Tok::Else {
            let j = self.jump();
            self.concat(&mut escapelist, j);
            self.patchtohere(flist);
            self.lx.next()?;
            self.block()?;
        } else {
            self.concat(&mut escapelist, flist);
        }
        self.patchtohere(escapelist);
        self.check_match(Tok::End, Tok::If, line)
    }

    fn localfunc(&mut self) -> PResult<()> {
        let name = self.str_checkname()?;
        self.new_localvar(name, 0)?;
        let v = Exp::new(K::Local, self.fr().freereg);
        self.reserveregs(1);
        self.adjustlocalvars(1);
        let line = self.lx.line;
        let mut b = self.body(false, line)?;
        self.storevar(&v, &mut b);
        // The function sees itself only from here on.
        let fs = self.f();
        let pc = fs.pc();
        let idx = fs.actvar[fs.nactvar - 1] as usize;
        fs.locvars[idx].startpc = pc;
        Ok(())
    }

    fn localstat(&mut self) -> PResult<()> {
        let mut nvars = 0usize;
        loop {
            let n = self.str_checkname()?;
            self.new_localvar(n, nvars)?;
            nvars += 1;
            if !self.testnext(Tok::Ch(b','))? {
                break;
            }
        }
        let (nexps, mut e) = if self.testnext(Tok::Ch(b'='))? { self.explist1()? } else { (0, Exp::new(K::Void, 0)) };
        self.adjust_assign(nvars as i32, nexps, &mut e);
        self.adjustlocalvars(nvars);
        Ok(())
    }

    fn funcstat(&mut self, line: i32) -> PResult<()> {
        self.lx.next()?;
        let mut v = self.singlevar()?;
        let mut needself = false;
        while self.lx.t == Tok::Ch(b'.') {
            self.field(&mut v)?;
        }
        if self.lx.t == Tok::Ch(b':') {
            needself = true;
            self.field(&mut v)?;
        }
        let mut b = self.body(needself, line)?;
        self.storevar(&v, &mut b);
        self.fixline(line);
        Ok(())
    }

    fn exprstat(&mut self) -> PResult<()> {
        let v = self.primaryexp()?;
        if v.k == K::Call {
            // A call statement keeps no results.
            set_c(&mut self.f().code[v.info as usize], 1);
        } else {
            let mut lhs = vec![v];
            self.restassign(&mut lhs)?;
        }
        Ok(())
    }

    fn retstat(&mut self) -> PResult<()> {
        self.lx.next()?;
        let first;
        let mut nret;
        if Self::block_follow(self.lx.t) || self.lx.t == Tok::Ch(b';') {
            first = 0;
            nret = 0;
        } else {
            let (n, mut e) = self.explist1()?;
            nret = n;
            if has_multret(e.k) {
                self.setmultret(&mut e);
                if e.k == K::Call && nret == 1 {
                    set_op(&mut self.f().code[e.info as usize], OP_TAILCALL);
                }
                first = self.fr().nactvar as i32;
                nret = MULTRET;
            } else if nret == 1 {
                first = self.exp2anyreg(&mut e);
            } else {
                self.exp2nextreg(&mut e);
                first = self.fr().nactvar as i32;
            }
        }
        self.ret(first, nret);
        Ok(())
    }

    /// Parses one statement; true if it must be the last of its block.
    fn statement(&mut self) -> PResult<bool> {
        let line = self.lx.line;
        match self.lx.t {
            Tok::If => self.ifstat(line)?,
            Tok::While => self.whilestat(line)?,
            Tok::Do => {
                self.lx.next()?;
                self.block()?;
                self.check_match(Tok::End, Tok::Do, line)?;
            }
            Tok::For => self.forstat(line)?,
            Tok::Repeat => self.repeatstat(line)?,
            Tok::Function => self.funcstat(line)?,
            Tok::Local => {
                self.lx.next()?;
                if self.testnext(Tok::Function)? {
                    self.localfunc()?;
                } else {
                    self.localstat()?;
                }
            }
            Tok::Return => {
                self.retstat()?;
                return Ok(true);
            }
            Tok::Break => {
                self.lx.next()?;
                self.breakstat()?;
                return Ok(true);
            }
            _ => self.exprstat()?,
        }
        Ok(false)
    }

    fn chunk(&mut self) -> PResult<()> {
        let mut islast = false;
        self.enterlevel()?;
        while !islast && !Self::block_follow(self.lx.t) {
            islast = self.statement()?;
            self.testnext(Tok::Ch(b';'))?;
            let fs = self.f();
            fs.freereg = fs.nactvar as i32;
            self.check_pending()?;
        }
        self.leavelevel();
        Ok(())
    }
}
