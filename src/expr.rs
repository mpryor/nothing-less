//! The expression language of `:where` and `:let`, ported from
//! nless/expr.py.  Same lexer, grammar, compile-time kind checks, error
//! text, three-valued logic and decimal arithmetic.
//!
//! Known gap: Python's Decimal has 34 digits and unbounded exponents;
//! rust_decimal has 28 digits and a scale of at most 28.  Values outside
//! that are "not a number" here.

use std::str::FromStr;
use std::sync::LazyLock;

use fancy_regex::Regex as FRegex;
use regex::Regex;
use rust_decimal::{Decimal, RoundingStrategy};

use crate::types::looks_numeric;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Num,
    Str,
    Bool,
    Cell,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Num => "number",
            Kind::Str => "text",
            Kind::Bool => "condition",
            Kind::Cell => "column",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Num(Decimal),
    Str(String),
    Bool(bool),
}

pub type V = Option<Value>;

#[derive(Debug)]
enum Node {
    Num(Decimal),
    Str(String),
    Col(usize),
    Neg(Box<Node>),
    Arith(char, Box<Node>, Box<Node>),
    Cmp { op: &'static str, mode: CmpMode, l: Box<Node>, r: Box<Node> },
    Regex { re: FRegex, want: bool, l: Box<Node> },
    And(Box<Node>, Box<Node>),
    Or(Box<Node>, Box<Node>),
    Not(Box<Node>),
    Text { f: &'static str, args: Vec<Node> },
    Abs(Box<Node>),
    Round(Box<Node>, i32),
    Bucket(Box<Node>, i64),
}

#[derive(Debug, Clone, Copy)]
enum CmpMode {
    Text,
    Number,
    Cells,
}

/// A compiled expression.
#[derive(Debug)]
pub struct Expr {
    pub source: String,
    pub kind: Kind,
    /// Columns it reads, as the resolver named them, in order of use.
    pub columns: Vec<String>,
    node: Node,
}

pub type Resolver<'a> = &'a dyn Fn(&str) -> Option<String>;

const FUNCTION_NAMES: [&str; 9] =
    ["contains", "startswith", "endswith", "len", "upper", "lower", "abs", "bucket", "round"];

static TOKEN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"^\s*(?:(?P<num>(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)|(?P<str>"[^"]*"|'[^']*')|(?P<col>`[^`]+`)|(?P<name>[A-Za-z_][A-Za-z0-9_.]*)|(?P<op>&&|\|\||==|!=|<=|>=|=~|!~|[-+*/()<>=!,]))"#,
    )
    .unwrap()
});

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Num(String),
    Str(String),
    Col(String),
    Name(String),
    Op(String),
}

impl Tok {
    fn text(&self) -> String {
        match self {
            Tok::Num(s) | Tok::Name(s) | Tok::Op(s) => s.clone(),
            Tok::Str(s) => format!("'{s}'"),
            Tok::Col(s) => format!("`{s}`"),
        }
    }
}

fn lex(src: &str) -> Result<Vec<Tok>, String> {
    let end = src.trim_end().len();
    let mut pos = 0;
    let mut out = vec![];
    while pos < end {
        let rest = &src[pos..];
        let Some(c) = TOKEN_RE.captures(rest) else {
            let r = rest.trim_start();
            let ch = r.chars().next().unwrap_or(' ');
            if matches!(ch, '"' | '\'' | '`') {
                return Err(format!("unclosed {ch} quote"));
            }
            return Err(format!("unexpected '{ch}'"));
        };
        pos += c.get(0).unwrap().end();
        out.push(if let Some(m) = c.name("num") {
            Tok::Num(m.as_str().into())
        } else if let Some(m) = c.name("str") {
            let s = m.as_str();
            Tok::Str(s[1..s.len() - 1].into())
        } else if let Some(m) = c.name("col") {
            let s = m.as_str();
            Tok::Col(s[1..s.len() - 1].into())
        } else if let Some(m) = c.name("name") {
            match m.as_str().to_lowercase().as_str() {
                "and" => Tok::Op("&&".into()),
                "or" => Tok::Op("||".into()),
                "not" => Tok::Op("!".into()),
                _ => Tok::Name(m.as_str().into()),
            }
        } else {
            Tok::Op(c.name("op").unwrap().as_str().into())
        });
    }
    Ok(out)
}

fn to_decimal(text: &str) -> Option<Decimal> {
    let t = text.replace(',', "");
    if t.contains(['e', 'E']) {
        Decimal::from_scientific(&t).ok()
    } else {
        Decimal::from_str(&t).ok()
    }
}

/// `to_number`: a value as a number, or None.
pub fn to_number(v: &V) -> Option<Decimal> {
    match v {
        Some(Value::Num(d)) => Some(*d),
        Some(Value::Str(s)) => {
            let t = crate::pyfmt::py_strip(s);
            if looks_numeric(t) { to_decimal(t) } else { None }
        }
        _ => None,
    }
}

/// `format_value`
pub fn format_value(v: &V) -> String {
    match v {
        None => String::new(),
        Some(Value::Bool(true)) => "true".into(),
        Some(Value::Bool(false)) => "false".into(),
        Some(Value::Num(d)) => {
            let mut d = *d;
            if d.is_zero() {
                d.set_sign_positive(true);
            }
            d.to_string()
        }
        Some(Value::Str(s)) => s.clone(),
    }
}

struct Parser<'a> {
    toks: Vec<Tok>,
    i: usize,
    resolve: Option<Resolver<'a>>,
    columns: Vec<String>,
}

type R<T> = Result<T, String>;

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.i)
    }

    fn take_op(&mut self, op: &str) -> bool {
        if matches!(self.peek(), Some(Tok::Op(o)) if o == op) {
            self.i += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, op: &str) -> R<()> {
        if self.take_op(op) {
            return Ok(());
        }
        match self.peek() {
            Some(t) => Err(format!("expected '{op}' but found '{}'", t.text())),
            None => Err(format!("expected '{op}' but found the end")),
        }
    }

    fn parse(&mut self) -> R<(Kind, Node)> {
        if self.toks.is_empty() {
            return Err("empty expression".into());
        }
        let n = self.or_()?;
        if let Some(t) = self.peek() {
            if *t == Tok::Op(",".into())
                && self.i > 0
                && matches!(self.toks[self.i - 1], Tok::Num(_))
            {
                return Err("unexpected ','; write a number without thousands separators, such as 1200 for 1,200".into());
            }
            return Err(format!("unexpected '{}'", t.text()));
        }
        Ok(n)
    }

    fn or_(&mut self) -> R<(Kind, Node)> {
        let mut l = self.and_()?;
        while self.take_op("||") {
            let r = self.and_()?;
            l = (Kind::Bool, Node::Or(Box::new(logic("||", l)?), Box::new(logic("||", r)?)));
        }
        Ok(l)
    }

    fn and_(&mut self) -> R<(Kind, Node)> {
        let mut l = self.not_()?;
        while self.take_op("&&") {
            let r = self.not_()?;
            l = (Kind::Bool, Node::And(Box::new(logic("&&", l)?), Box::new(logic("&&", r)?)));
        }
        Ok(l)
    }

    fn not_(&mut self) -> R<(Kind, Node)> {
        if self.take_op("!") {
            let (k, n) = self.not_()?;
            if k != Kind::Bool {
                return Err(format!("'!' needs a condition, got a {}", k.name()));
            }
            return Ok((Kind::Bool, Node::Not(Box::new(n))));
        }
        self.cmp()
    }

    fn cmp(&mut self) -> R<(Kind, Node)> {
        let l = self.sum()?;
        const OPS: [&str; 9] = ["==", "=", "!=", "<", "<=", ">", ">=", "=~", "!~"];
        let Some(Tok::Op(op)) = self.peek().cloned() else { return Ok(l) };
        let Some(op) = OPS.iter().find(|o| **o == op) else { return Ok(l) };
        self.i += 1;
        let r_literal = match self.peek() {
            Some(Tok::Str(s)) => Some(s.clone()),
            _ => None,
        };
        let l_literal = match &l.1 {
            Node::Str(s) => Some(s.clone()),
            _ => None,
        };
        let r = self.sum()?;
        let node = if *op == "=~" || *op == "!~" {
            let Some(pat) = r_literal.filter(|_| matches!(r.1, Node::Str(_))) else {
                return Err(format!("'{op}' needs a quoted regex on the right"));
            };
            if !matches!(l.0, Kind::Cell | Kind::Str) {
                return Err(format!("'{op}' needs text on the left, got a {}", l.0.name()));
            }
            let re = FRegex::new(&format!("(?i){}", crate::delimiter::py_regex(&pat)))
                .map_err(|e| format!("invalid regex '{pat}': {e}"))?;
            (Kind::Bool, Node::Regex { re, want: *op == "=~", l: Box::new(l.1) })
        } else {
            let op: &'static str = if *op == "=" { "==" } else { op };
            let kinds = [l.0, r.0];
            if kinds.contains(&Kind::Bool) {
                return Err(format!("'{op}' cannot compare a condition; use && and ||"));
            }
            if kinds.contains(&Kind::Str) && kinds.contains(&Kind::Num) {
                return Err(format!("'{op}' compares a number with text; quote both sides or neither (a quoted value is compared as text)"));
            }
            if matches!(op, "<" | "<=" | ">" | ">=") {
                let lits = [
                    l_literal.filter(|_| matches!(l.1, Node::Str(_))),
                    r_literal.filter(|_| matches!(r.1, Node::Str(_))),
                ];
                for lit in lits.into_iter().flatten() {
                    if to_number(&Some(Value::Str(lit.clone()))).is_some() {
                        return Err(format!("'{lit}' is quoted, so '{op}' would compare it as text (where '1000' sorts before '{lit}'); remove the quotes to compare it as a number"));
                    }
                }
            }
            let mode = if kinds.contains(&Kind::Str) {
                CmpMode::Text
            } else if kinds.contains(&Kind::Num) {
                CmpMode::Number
            } else {
                CmpMode::Cells
            };
            (Kind::Bool, Node::Cmp { op, mode, l: Box::new(l.1), r: Box::new(r.1) })
        };
        if let Some(Tok::Op(o)) = self.peek() {
            if OPS.contains(&o.as_str()) {
                return Err("comparisons cannot be chained; join them with &&".into());
            }
        }
        Ok(node)
    }

    fn sum(&mut self) -> R<(Kind, Node)> {
        let mut l = self.prod()?;
        loop {
            let op = if self.take_op("+") {
                '+'
            } else if self.take_op("-") {
                '-'
            } else {
                return Ok(l);
            };
            let r = self.prod()?;
            l = arith(op, l, r)?;
        }
    }

    fn prod(&mut self) -> R<(Kind, Node)> {
        let mut l = self.unary()?;
        loop {
            let op = if self.take_op("*") {
                '*'
            } else if self.take_op("/") {
                '/'
            } else {
                return Ok(l);
            };
            let r = self.unary()?;
            l = arith(op, l, r)?;
        }
    }

    fn unary(&mut self) -> R<(Kind, Node)> {
        if self.take_op("-") {
            let (k, n) = self.unary()?;
            if !matches!(k, Kind::Num | Kind::Cell) {
                return Err(format!("'-' needs a number, got a {}", k.name()));
            }
            return Ok((Kind::Num, Node::Neg(Box::new(n))));
        }
        self.primary()
    }

    fn primary(&mut self) -> R<(Kind, Node)> {
        let Some(t) = self.peek().cloned() else {
            return Err("the expression ends too early".into());
        };
        self.i += 1;
        match t {
            Tok::Num(s) => {
                let d = to_decimal(&s).ok_or_else(|| format!("'{s}' is too large a number"))?;
                Ok((Kind::Num, Node::Num(d)))
            }
            Tok::Str(s) => Ok((Kind::Str, Node::Str(s))),
            Tok::Col(s) => self.column(&s),
            Tok::Name(s) => {
                if self.take_op("(") {
                    self.call(&s)
                } else {
                    self.column(&s)
                }
            }
            Tok::Op(o) if o == "(" => {
                let n = self.or_()?;
                self.expect(")")?;
                Ok(n)
            }
            other => Err(format!("unexpected '{}'", other.text())),
        }
    }

    fn column(&mut self, name: &str) -> R<(Kind, Node)> {
        let name = match self.resolve {
            Some(r) => r(name).ok_or_else(|| format!("no column '{name}'"))?,
            None => name.to_string(),
        };
        let idx = match self.columns.iter().position(|c| *c == name) {
            Some(i) => i,
            None => {
                self.columns.push(name);
                self.columns.len() - 1
            }
        };
        Ok((Kind::Cell, Node::Col(idx)))
    }

    fn call(&mut self, name: &str) -> R<(Kind, Node)> {
        let f = name.to_lowercase();
        let Some(&fname) = FUNCTION_NAMES.iter().find(|n| **n == f) else {
            return Err(format!(
                "unknown function '{name}' (have: {})",
                FUNCTION_NAMES.join(", ")
            ));
        };
        let mut args: Vec<(Kind, Node)> = vec![];
        let mut digits: Option<i32> = None;
        if !self.take_op(")") {
            loop {
                if fname == "round" && args.len() == 1 {
                    digits = Some(self.round_digits()?);
                } else {
                    args.push(self.or_()?);
                }
                if self.take_op(")") {
                    break;
                }
                self.expect(",")?;
            }
        }
        if fname == "round" {
            if args.len() != 1 {
                return Err("round() takes a number and an optional digit count".into());
            }
            let (k, n) = args.pop().unwrap();
            if !matches!(k, Kind::Num | Kind::Cell) {
                return Err(format!("round() needs a number, got a {}", k.name()));
            }
            return Ok((Kind::Num, Node::Round(Box::new(n), digits.unwrap_or(0))));
        }
        let arity = match fname {
            "contains" | "startswith" | "endswith" | "bucket" => 2,
            _ => 1,
        };
        if args.len() != arity {
            let s = if arity != 1 { "s" } else { "" };
            return Err(format!("{fname}() takes {arity} argument{s}"));
        }
        match fname {
            "abs" => {
                let (k, n) = args.pop().unwrap();
                if !matches!(k, Kind::Num | Kind::Cell) {
                    return Err(format!("abs() needs a number, got a {}", k.name()));
                }
                Ok((Kind::Num, Node::Abs(Box::new(n))))
            }
            "bucket" => {
                let (sk, sn) = args.pop().unwrap();
                let (ck, cn) = args.pop().unwrap();
                if !matches!(ck, Kind::Cell | Kind::Str) {
                    return Err(format!(
                        "bucket() needs a column of timestamps, got a {}",
                        ck.name()
                    ));
                }
                let Node::Str(size) = sn else {
                    let _ = sk;
                    return Err("bucket() needs its bucket size in quotes, like bucket(time, '5m')".into());
                };
                let w = crate::timebucket::parse_window(&size)
                    .map_err(|e| format!("bucket(): {e}"))?;
                Ok((Kind::Str, Node::Bucket(Box::new(cn), w)))
            }
            _ => {
                for (k, _) in &args {
                    if !matches!(k, Kind::Cell | Kind::Str) {
                        return Err(format!("{fname}() needs text, got a {}", k.name()));
                    }
                }
                let kind = match fname {
                    "len" => Kind::Num,
                    "upper" | "lower" => Kind::Str,
                    _ => Kind::Bool,
                };
                Ok((kind, Node::Text { f: fname, args: args.into_iter().map(|a| a.1).collect() }))
            }
        }
    }

    fn round_digits(&mut self) -> R<i32> {
        let neg = self.take_op("-");
        match self.peek() {
            Some(Tok::Num(s)) if s.bytes().all(|b| b.is_ascii_digit()) => {
                let d: i32 = s.parse().map_err(|_| "round() digits must be a whole number, like round(x, 2)".to_string())?;
                self.i += 1;
                Ok(if neg { -d } else { d })
            }
            _ => Err("round() digits must be a whole number, like round(x, 2)".into()),
        }
    }
}

fn logic(op: &str, (k, n): (Kind, Node)) -> R<Node> {
    if k != Kind::Bool {
        return Err(format!(
            "'{op}' joins conditions, got a {}; compare it with something first",
            k.name()
        ));
    }
    Ok(n)
}

fn arith(op: char, l: (Kind, Node), r: (Kind, Node)) -> R<(Kind, Node)> {
    for k in [l.0, r.0] {
        if !matches!(k, Kind::Num | Kind::Cell) {
            return Err(format!("'{op}' needs numbers, got a {}", k.name()));
        }
    }
    Ok((Kind::Num, Node::Arith(op, Box::new(l.1), Box::new(r.1))))
}

/// `compile_expr`
pub fn compile_expr(source: &str, resolve: Option<Resolver>) -> Result<Expr, String> {
    let source = crate::pyfmt::py_strip(source).to_string();
    let toks = lex(&source)?;
    let mut p = Parser { toks, i: 0, resolve, columns: vec![] };
    let (kind, node) = p.parse()?;
    Ok(Expr { source, kind, columns: p.columns, node })
}

/// `compile_condition`
pub fn compile_condition(source: &str, resolve: Option<Resolver>) -> Result<Expr, String> {
    let e = compile_expr(source, resolve)?;
    if e.kind != Kind::Bool {
        return Err(format!(
            "a filter needs a condition, but this is a {}; compare it with something, e.g. latency > 500",
            e.kind.name()
        ));
    }
    Ok(e)
}

fn py_cmp<T: PartialOrd>(op: &str, a: &T, b: &T) -> bool {
    match op {
        "==" => a == b,
        "!=" => a != b,
        "<" => a < b,
        "<=" => a <= b,
        ">" => a > b,
        _ => a >= b,
    }
}

fn as_text(v: V) -> Option<String> {
    match v? {
        Value::Str(s) => Some(s),
        Value::Num(d) => Some(format_value(&Some(Value::Num(d)))),
        Value::Bool(b) => Some(if b { "True".into() } else { "False".into() }),
    }
}

impl Expr {
    /// Evaluate against one row; `get(i)` is the cell of `self.columns[i]`
    /// (None when the row lacks it).
    pub fn eval<'c>(&self, get: &dyn Fn(usize) -> Option<&'c str>) -> V {
        eval(&self.node, get)
    }

    /// A `where` row matches only when the result is exactly true.
    pub fn matches<'c>(&self, get: &dyn Fn(usize) -> Option<&'c str>) -> V {
        self.eval(get)
    }
}

fn eval<'c>(n: &Node, get: &dyn Fn(usize) -> Option<&'c str>) -> V {
    match n {
        Node::Num(d) => Some(Value::Num(*d)),
        Node::Str(s) => Some(Value::Str(s.clone())),
        Node::Col(i) => get(*i).map(|s| Value::Str(s.to_string())),
        Node::Neg(a) => to_number(&eval(a, get)).map(|d| Value::Num(-d)),
        Node::Arith(op, a, b) => {
            let a = to_number(&eval(a, get))?;
            let b = to_number(&eval(b, get))?;
            let r = match op {
                '+' => a.checked_add(b),
                '-' => a.checked_sub(b),
                '*' => a.checked_mul(b),
                _ => a.checked_div(b),
            }?;
            // Python's exponent rules: + and - keep the finer of the two
            // scales, * adds them; zeros keep theirs too ("0.0", not "0")
            let want = match op {
                '+' | '-' => Some(a.scale().max(b.scale())),
                '*' => Some(a.scale() + b.scale()),
                _ => None,
            };
            let mut r = if *op == '/' { r.normalize().max_scale_with(a, b) } else { r };
            if let Some(w) = want.filter(|w| *w <= 28 && *w > r.scale()) {
                r.rescale(w);
            }
            Some(Value::Num(r))
        }
        Node::Cmp { op, mode, l, r } => {
            let a = eval(l, get)?;
            let b = eval(r, get)?;
            let ordering = matches!(*op, "<" | "<=" | ">" | ">=");
            match mode {
                CmpMode::Text => {
                    let (a, b) = (as_text(Some(a))?, as_text(Some(b))?);
                    Some(Value::Bool(py_cmp(op, &a, &b)))
                }
                CmpMode::Number => {
                    let (na, nb) = (to_number(&Some(a)), to_number(&Some(b)));
                    match (na, nb) {
                        (Some(x), Some(y)) => Some(Value::Bool(py_cmp(op, &x, &y))),
                        _ if ordering => None,
                        _ => Some(Value::Bool(*op == "!=")),
                    }
                }
                CmpMode::Cells => {
                    let (na, nb) = (to_number(&Some(a.clone())), to_number(&Some(b.clone())));
                    if let (Some(x), Some(y)) = (na, nb) {
                        return Some(Value::Bool(py_cmp(op, &x, &y)));
                    }
                    if !ordering || (na.is_none() && nb.is_none()) {
                        let (a, b) = (as_text(Some(a))?, as_text(Some(b))?);
                        return Some(Value::Bool(py_cmp(op, &a, &b)));
                    }
                    None
                }
            }
        }
        Node::Regex { re, want, l } => {
            let s = as_text(eval(l, get))?;
            let found = re.is_match(&s).unwrap_or(false);
            Some(Value::Bool(found == *want))
        }
        Node::And(a, b) => {
            let x = eval(a, get);
            if x == Some(Value::Bool(false)) {
                return x;
            }
            let y = eval(b, get);
            if y == Some(Value::Bool(false)) {
                return y;
            }
            if x.is_none() || y.is_none() { None } else { Some(Value::Bool(true)) }
        }
        Node::Or(a, b) => {
            let x = eval(a, get);
            if x == Some(Value::Bool(true)) {
                return x;
            }
            let y = eval(b, get);
            if y == Some(Value::Bool(true)) {
                return y;
            }
            if x.is_none() || y.is_none() { None } else { Some(Value::Bool(false)) }
        }
        Node::Not(a) => match eval(a, get)? {
            Value::Bool(b) => Some(Value::Bool(!b)),
            _ => None,
        },
        Node::Text { f, args } => {
            let vals: Option<Vec<String>> = args.iter().map(|a| as_text(eval(a, get))).collect();
            let v = vals?;
            Some(match *f {
                "contains" => Value::Bool(v[0].contains(v[1].as_str())),
                "startswith" => Value::Bool(v[0].starts_with(v[1].as_str())),
                "endswith" => Value::Bool(v[0].ends_with(v[1].as_str())),
                "len" => Value::Num(Decimal::from(v[0].chars().count())),
                "upper" => Value::Str(v[0].to_uppercase()),
                _ => Value::Str(v[0].to_lowercase()),
            })
        }
        Node::Abs(a) => to_number(&eval(a, get)).map(|d| Value::Num(d.abs())),
        Node::Round(a, digits) => {
            let d = to_number(&eval(a, get))?;
            let r = if *digits >= 0 {
                let mut r = d.round_dp_with_strategy(*digits as u32, RoundingStrategy::MidpointAwayFromZero);
                r.rescale(*digits as u32);
                r
            } else {
                let q = Decimal::from(10i64.checked_pow((-digits) as u32)?);
                (d / q).round_dp_with_strategy(0, RoundingStrategy::MidpointAwayFromZero) * q
            };
            Some(Value::Num(r))
        }
        Node::Bucket(a, w) => {
            let s = as_text(eval(a, get))?;
            crate::timebucket::bucket_start(&s, *w).map(Value::Str)
        }
    }
}

trait IdealScale {
    fn max_scale_with(self, a: Decimal, b: Decimal) -> Decimal;
}

impl IdealScale for Decimal {
    /// Python's Decimal division gives an exact quotient the exponent
    /// `exp(a) - exp(b)` when it can (`100/10` is `10`, `1.0/4` is `0.25`).
    fn max_scale_with(self, a: Decimal, b: Decimal) -> Decimal {
        let ideal = a.scale() as i64 - b.scale() as i64;
        let mut r = self;
        if ideal > r.scale() as i64 {
            r.rescale(ideal as u32);
        }
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(src: &str) -> String {
        let row: Vec<(&str, &str)> = vec![
            ("latency", "612"),
            ("status", "200"),
            ("msg", "Timeout [x]"),
            ("a", "0.1"),
            ("b", "0.2"),
            ("empty", ""),
            ("txt", "n/a"),
            ("start", "2026-01-02"),
            ("end", "2026-01-10"),
            ("user.name", "Bob"),
            ("my col", "7"),
            ("zip", "01234"),
            ("money", "1,234.50"),
        ];
        let e = compile_expr(src, None).unwrap();
        let get = |i: usize| row.iter().find(|(k, _)| *k == e.columns[i]).map(|(_, v)| *v);
        format_value(&e.eval(&get))
    }

    #[test]
    fn python_examples() {
        for (src, want) in [
            ("2 + 3 * 4", "14"),
            ("- 2 - - 2", "0"),
            ("10 / 4", "2.5"),
            ("1e3 + 1", "1001"),
            ("`my col` * 2", "14"),
            ("user.name == 'bob'", "false"),
            ("msg =~ 'timeout'", "true"),
            ("start < end", "true"),
            ("zip == '01234'", "true"),
            ("zip == 1234", "true"),
            ("empty == ''", "true"),
            ("latency / 1000", "0.612"),
            ("100 / 10", "10"),
            ("round(1 / 3, 2)", "0.33"),
            ("round(2.5)", "3"),
            ("round(-2.5)", "-3"),
            ("round(1234, -2)", "1200"),
            ("0 - a * 0", "0.0"),
            ("txt > 5", ""),
            ("txt == 5", "false"),
            ("txt != 5", "true"),
            ("upper(txt)", "N/A"),
            ("money * 2", "2469.00"),
        ] {
            assert_eq!(run(src), want, "{src}");
        }
    }

    #[test]
    fn errors() {
        for (src, want) in [
            ("", "empty expression"),
            ("a < b < c", "comparisons cannot be chained; join them with &&"),
            ("a > '5'", "'5' is quoted, so '>' would compare it as text (where '1000' sorts before '5'); remove the quotes to compare it as a number"),
            ("1,200 > a", "unexpected ','; write a number without thousands separators, such as 1200 for 1,200"),
            ("'abc", "unclosed ' quote"),
            ("a + ", "the expression ends too early"),
            ("foo(a)", "unknown function 'foo' (have: contains, startswith, endswith, len, upper, lower, abs, bucket, round)"),
            ("len(a, b)", "len() takes 1 argument"),
            ("a && b", "'&&' joins conditions, got a column; compare it with something first"),
        ] {
            assert_eq!(compile_expr(src, None).unwrap_err(), want, "{src}");
        }
        assert!(compile_condition("latency", None).unwrap_err().starts_with("a filter needs a condition"));
    }
}
