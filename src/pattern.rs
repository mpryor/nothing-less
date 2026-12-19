//! A pattern with groups, matched at the start of a line without the regex
//! engine.
//!
//! The patterns that cut a line into columns are nearly all a run of one
//! kind of byte, then some fixed text, then another run: `(\S+) \[([^\]]+)\]
//! (\d+)`.  The regex engine reads such a line a byte at a time through a
//! table of states, and keeps where each group began as it goes.  Here the
//! pattern is turned into a short list of steps, each a loop over one run or
//! a compare with the fixed text, and a step that could have taken less
//! leaves a mark to come back to.
//!
//! That is the way Python's `re` works, and the regex engine gives the same
//! groups by another road, so the three agree.  It can take far longer than
//! the engine on a pattern made to be slow, so each line has a number of
//! steps back it may take, and past it the line is left to the engine.
//!
//! Only a line of ASCII is read here: `\w` and `\d` hold the letters and
//! digits of every script, and the tables here hold the ASCII ones.

use regex_syntax::hir::{Class, Hir, HirKind, Look};

/// A group that took no part in the match.
pub const NONE: u32 = u32::MAX;

/// The most steps the list may have: a pattern that needs more is left to
/// the engine.
const MOST_OPS: usize = 2048;

#[derive(Clone, Copy, Debug)]
enum Op {
    /// These bytes of `lits`.
    Lit(u32, u32),
    /// Bytes of a set, `min` to `max` of them.  `sure`: what comes next
    /// cannot start with a byte of the set, so the whole run or nothing.
    /// `until`: the one byte not in the set, when there is just one.
    /// `then`: the byte that must come after the run, when plain text comes
    /// next, so that the run is ended only where that byte is.
    Run { set: u32, min: u32, max: u32, greedy: bool, sure: bool, until: Option<u8>, then: Option<u8> },
    /// Where a group starts or ends.
    Save(u32),
    /// Two ways on: the next step and this one; `first` if the next step is
    /// the one to try first.
    Split(u32, bool),
    Jump(u32),
    Start,
    End,
    /// Between a word byte and one that is not (or not between, if false).
    Word(bool),
    Match,
}

#[derive(Debug)]
pub struct Program {
    ops: Vec<Op>,
    sets: Vec<[bool; 256]>,
    lits: Vec<u8>,
    /// Two places for each group, the whole match being group 0.
    slots: usize,
}

/// A place to come back to.
enum Frame {
    At { pc: u32, pos: u32 },
    Slot { i: u32, old: u32 },
    /// A run that took all it could: give one back, down to `low`.
    Back { pc: u32, pos: u32, low: u32 },
    /// A run that took as little as it could: take one more, up to `high`.
    More { pc: u32, pos: u32, high: u32 },
}

/// What is kept between lines, so that a line allocates nothing.
#[derive(Default)]
pub struct Scratch {
    /// Start and end of each group of the last line matched, or `NONE`.
    pub slots: Vec<u32>,
    stack: Vec<Frame>,
}

#[derive(Debug, PartialEq)]
pub enum Found {
    Yes,
    No,
    /// Too many steps back: ask the engine.
    GaveUp,
}

/// Whether a pattern is one that the `regex` crate matches as it is
/// written: no look around, no reference to a group, nothing kept.
fn plain(e: &fancy_regex::Expr) -> bool {
    use fancy_regex::{Assertion as A, Expr as E};
    match e {
        E::Empty | E::Any { .. } | E::Literal { .. } | E::Delegate { .. } => true,
        E::Assertion(a) => matches!(a, A::StartText | A::EndText | A::WordBoundary | A::NotWordBoundary),
        E::Concat(all) | E::Alt(all) => all.iter().all(plain),
        E::Group(child) => plain(child),
        E::Repeat { child, .. } => plain(child),
        _ => false,
    }
}

impl Program {
    /// The steps for `pattern` (Rust syntax, with no anchor added), or
    /// None when it has something this does not do.
    pub fn new(pattern: &str) -> Option<Program> {
        if !pattern.is_ascii() {
            // a letter outside ASCII can fold to one inside it
            return None;
        }
        // as the regex library reads it: a pattern that it gives whole to
        // the `regex` crate, in the words it gives it (`a++` is not `(a+)+`)
        let tree = fancy_regex::Expr::parse_tree(pattern).ok()?;
        if !plain(&tree.expr) {
            return None;
        }
        let mut pattern = String::new();
        tree.expr.to_str(&mut pattern, 0);
        let hir = regex_syntax::ParserBuilder::new().unicode(false).utf8(false).build().parse(&pattern).ok()?;
        // every group has its two places, one in a part left out as well
        let slots = 2 * (hir.properties().explicit_captures_len() + 1);
        let mut p = Program { ops: vec![], sets: vec![], lits: vec![], slots };
        p.save(0)?;
        p.emit(&hir)?;
        p.save(1)?;
        p.ops.push(Op::Match);
        p.settle();
        Some(p)
    }

    /// How many groups the pattern has, the whole match not counted.
    pub fn groups(&self) -> usize {
        self.slots / 2 - 1
    }

    fn push(&mut self, op: Op) -> Option<()> {
        self.ops.push(op);
        (self.ops.len() <= MOST_OPS).then_some(())
    }

    fn save(&mut self, slot: usize) -> Option<()> {
        self.push(Op::Save(slot as u32))
    }

    fn set(&mut self, set: [bool; 256]) -> u32 {
        match self.sets.iter().position(|s| *s == set) {
            Some(i) => i as u32,
            None => {
                self.sets.push(set);
                (self.sets.len() - 1) as u32
            }
        }
    }

    /// The set of bytes `h` matches, when `h` is always one byte.
    fn one_byte(h: &Hir) -> Option<[bool; 256]> {
        let mut set = [false; 256];
        match h.kind() {
            HirKind::Class(Class::Bytes(c)) => {
                for r in c.ranges() {
                    for b in r.start()..=r.end() {
                        set[b as usize] = true;
                    }
                }
            }
            // `,|-` is made a class of letters, though the pattern is of bytes
            HirKind::Class(Class::Unicode(c)) if c.ranges().iter().all(|r| r.end().is_ascii()) => {
                for r in c.ranges() {
                    for b in r.start() as u8..=r.end() as u8 {
                        set[b as usize] = true;
                    }
                }
            }
            HirKind::Literal(l) if l.0.len() == 1 => set[l.0[0] as usize] = true,
            _ => return None,
        }
        Some(set)
    }

    fn run(&mut self, set: [bool; 256], min: u32, max: u32, greedy: bool) -> Option<()> {
        let mut out = set.iter().enumerate().filter(|(_, in_set)| !**in_set).map(|(b, _)| b as u8);
        let until = match (out.next(), out.next()) {
            (Some(b), None) => Some(b),
            _ => None,
        };
        let set = self.set(set);
        self.push(Op::Run { set, min, max, greedy, sure: false, until, then: None })
    }

    fn emit(&mut self, h: &Hir) -> Option<()> {
        match h.kind() {
            HirKind::Empty => {}
            HirKind::Literal(l) => {
                let at = self.lits.len() as u32;
                self.lits.extend_from_slice(&l.0);
                self.push(Op::Lit(at, l.0.len() as u32))?;
            }
            HirKind::Class(_) => self.run(Self::one_byte(h)?, 1, 1, true)?,
            HirKind::Look(l) => self.push(match l {
                Look::Start => Op::Start,
                Look::End => Op::End,
                Look::WordAscii => Op::Word(true),
                Look::WordAsciiNegate => Op::Word(false),
                _ => return None,
            })?,
            HirKind::Capture(c) => {
                self.save(c.index as usize * 2)?;
                self.emit(&c.sub)?;
                self.save(c.index as usize * 2 + 1)?;
            }
            HirKind::Concat(parts) => {
                for part in parts {
                    self.emit(part)?;
                }
            }
            HirKind::Alternation(ways) => {
                // split, way 1, jump out, split, way 2, jump out, last way
                let mut out = vec![];
                for (n, way) in ways.iter().enumerate() {
                    if n + 1 == ways.len() {
                        self.emit(way)?;
                        break;
                    }
                    let split = self.ops.len();
                    self.push(Op::Split(0, true))?;
                    self.emit(way)?;
                    out.push(self.ops.len());
                    self.push(Op::Jump(0))?;
                    self.ops[split] = Op::Split(self.ops.len() as u32, true);
                }
                for j in out {
                    self.ops[j] = Op::Jump(self.ops.len() as u32);
                }
            }
            HirKind::Repetition(r) => {
                let max = r.max.unwrap_or(u32::MAX);
                if let Some(set) = Self::one_byte(&r.sub) {
                    return self.run(set, r.min, max, r.greedy);
                }
                if matches!(r.sub.kind(), HirKind::Class(_)) {
                    return None;
                }
                // the part itself `min` times, then the rest as may be
                if r.min > 16 || (r.max.is_some() && max - r.min > 16) {
                    return None;
                }
                for _ in 0..r.min {
                    self.emit(&r.sub)?;
                }
                match r.max {
                    None => {
                        // a part that can be empty would go round for ever
                        if r.sub.properties().minimum_len() == Some(0) {
                            return None;
                        }
                        let split = self.ops.len();
                        self.push(Op::Split(0, r.greedy))?;
                        self.emit(&r.sub)?;
                        self.push(Op::Jump(split as u32))?;
                        self.ops[split] = Op::Split(self.ops.len() as u32, r.greedy);
                    }
                    Some(_) => {
                        // (part (part (part)?)?)?
                        let mut splits = vec![];
                        for _ in r.min..max {
                            splits.push(self.ops.len());
                            self.push(Op::Split(0, r.greedy))?;
                            self.emit(&r.sub)?;
                        }
                        for s in splits {
                            self.ops[s] = Op::Split(self.ops.len() as u32, r.greedy);
                        }
                    }
                }
            }
        }
        Some(())
    }

    /// Mark the runs that need no way back: the step after one (the ends
    /// of groups aside) must take a byte, and none it can take is of the run.
    fn settle(&mut self) {
        for pc in 0..self.ops.len() {
            let Op::Run { set, .. } = self.ops[pc] else { continue };
            let next = self.ops[pc + 1..].iter().find(|op| !matches!(op, Op::Save(_)));
            let first = match next {
                Some(&Op::Lit(at, _)) => Some(self.lits[at as usize]),
                _ => None,
            };
            let apart = match next {
                Some(&Op::Lit(at, _)) => !self.sets[set as usize][self.lits[at as usize] as usize],
                Some(&Op::Run { set: other, min, .. }) if min > 0 => {
                    let (a, b) = (&self.sets[set as usize], &self.sets[other as usize]);
                    !(0..256).any(|i| a[i] && b[i])
                }
                _ => false,
            };
            if let Op::Run { sure, then, .. } = &mut self.ops[pc] {
                *sure = apart;
                *then = first.filter(|_| !apart);
            }
        }
    }

    /// Match at the start of `t`.  On `Yes`, `s.slots` has the groups.
    #[inline]
    pub fn find(&self, t: &[u8], s: &mut Scratch) -> Found {
        s.slots.clear();
        s.slots.resize(self.slots, NONE);
        s.stack.clear();
        if t.len() >= NONE as usize {
            return Found::GaveUp;
        }
        let (slots, stack) = (&mut s.slots, &mut s.stack);
        // the byte that must follow the run before step `p`
        let then_of = |p: u32| match self.ops[p as usize - 1] {
            Op::Run { then, .. } => then,
            _ => None,
        };
        let (mut pc, mut pos) = (0usize, 0usize);
        let mut left = 8 * t.len() + 256;
        loop {
            let ok = match self.ops[pc] {
                Op::Lit(at, n) => {
                    let lit = &self.lits[at as usize..(at + n) as usize];
                    let ok = t[pos..].starts_with(lit);
                    pos += lit.len();
                    ok
                }
                Op::Run { set, min, max, greedy, sure, until, then } => {
                    let most = if max == u32::MAX { t.len() } else { t.len().min(pos + max as usize) };
                    let end = match until {
                        Some(b) => memchr::memchr(b, &t[pos..most]).map_or(most, |i| pos + i),
                        None => {
                            let set = &self.sets[set as usize];
                            let mut e = pos;
                            while e < most && set[t[e] as usize] {
                                e += 1;
                            }
                            e
                        }
                    };
                    let low = pos + min as usize;
                    if end < low {
                        false
                    } else {
                        if sure || end == low {
                            pos = end;
                            true
                        } else if let Some(b) = then {
                            // only where `b` is can the run end
                            let places = &t[low..(end + 1).min(t.len())];
                            let at = if greedy { memchr::memrchr(b, places) } else { memchr::memchr(b, places) };
                            match at {
                                None => false,
                                Some(at) => {
                                    pos = low + at;
                                    if greedy && pos > low {
                                        stack.push(Frame::Back { pc: pc as u32 + 1, pos: pos as u32, low: low as u32 });
                                    } else if !greedy && pos < end {
                                        stack.push(Frame::More { pc: pc as u32 + 1, pos: pos as u32, high: end as u32 });
                                    }
                                    true
                                }
                            }
                        } else if greedy {
                            stack.push(Frame::Back { pc: pc as u32 + 1, pos: end as u32, low: low as u32 });
                            pos = end;
                            true
                        } else {
                            stack.push(Frame::More { pc: pc as u32 + 1, pos: low as u32, high: end as u32 });
                            pos = low;
                            true
                        }
                    }
                }
                Op::Save(i) => {
                    // with nowhere to come back to, the old place is never wanted
                    if !stack.is_empty() {
                        stack.push(Frame::Slot { i, old: slots[i as usize] });
                    }
                    slots[i as usize] = pos as u32;
                    true
                }
                Op::Split(other, first) => {
                    if first {
                        stack.push(Frame::At { pc: other, pos: pos as u32 });
                    } else {
                        stack.push(Frame::At { pc: pc as u32 + 1, pos: pos as u32 });
                        pc = other as usize - 1;
                    }
                    true
                }
                Op::Jump(to) => {
                    pc = to as usize - 1;
                    true
                }
                Op::Start => pos == 0,
                Op::End => pos == t.len(),
                Op::Word(want) => {
                    let before = pos > 0 && is_word(t[pos - 1]);
                    let after = pos < t.len() && is_word(t[pos]);
                    (before != after) == want
                }
                Op::Match => return Found::Yes,
            };
            if ok {
                pc += 1;
                continue;
            }
            loop {
                match stack.pop() {
                    None => return Found::No,
                    Some(Frame::Slot { i, old }) => slots[i as usize] = old,
                    Some(Frame::At { pc: p, pos: q }) => {
                        (pc, pos) = (p as usize, q as usize);
                        break;
                    }
                    Some(Frame::Back { pc: p, pos: q, low }) => {
                        if let Some(b) = then_of(p) {
                            let Some(at) = memchr::memrchr(b, &t[low as usize..q as usize]) else { continue };
                            let q = low + at as u32;
                            if q > low {
                                stack.push(Frame::Back { pc: p, pos: q, low });
                            }
                            (pc, pos) = (p as usize, q as usize);
                            break;
                        }
                        if q - 1 > low {
                            stack.push(Frame::Back { pc: p, pos: q - 1, low });
                        }
                        (pc, pos) = (p as usize, q as usize - 1);
                        break;
                    }
                    Some(Frame::More { pc: p, pos: q, high }) => {
                        if let Some(b) = then_of(p) {
                            let Some(at) = memchr::memchr(b, &t[q as usize + 1..(high as usize + 1).min(t.len())]) else { continue };
                            let q = q + 1 + at as u32;
                            if q < high {
                                stack.push(Frame::More { pc: p, pos: q, high });
                            }
                            (pc, pos) = (p as usize, q as usize);
                            break;
                        }
                        if q + 1 < high {
                            stack.push(Frame::More { pc: p, pos: q + 1, high });
                        }
                        (pc, pos) = (p as usize, q as usize + 1);
                        break;
                    }
                }
            }
            left -= 1;
            if left == 0 {
                return Found::GaveUp;
            }
        }
    }
}

#[inline]
fn is_word(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Numbers that look random, the same each run.
    struct Dice(u64);

    impl Dice {
        fn roll(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % n
        }
    }

    /// The groups the engine finds, as the app builds it: the pattern
    /// anchored at the start, by fancy-regex.
    fn by_engine(re: &fancy_regex::Regex, line: &str) -> Option<Vec<u32>> {
        let c = re.captures(line).unwrap()?;
        Some((0..c.len()).flat_map(|g| c.get(g).map_or([NONE, NONE], |m| [m.start() as u32, m.end() as u32])).collect())
    }

    fn same(pattern: &str, lines: &[String]) -> (usize, usize) {
        let re = fancy_regex::Regex::new(&format!("^(?:{pattern})")).unwrap();
        let p = Program::new(pattern).unwrap_or_else(|| panic!("no steps for {pattern}"));
        assert_eq!(p.groups(), re.captures_len() - 1, "{pattern}");
        let mut s = Scratch::default();
        let (mut found, mut gave_up) = (0, 0);
        for line in lines {
            let want = by_engine(&re, line);
            match p.find(line.as_bytes(), &mut s) {
                Found::Yes => assert_eq!(Some(&s.slots), want.as_ref(), "{pattern} on {line:?}"),
                Found::No => assert_eq!(None, want, "{pattern} on {line:?}"),
                Found::GaveUp => gave_up += 1,
            }
            found += want.is_some() as usize;
        }
        (found, gave_up)
    }

    #[test]
    fn simple_patterns() {
        let lines: Vec<String> = ["12,ab,x y", "12,ab,", ",ab,c", "12;ab", "", "7,_,\t", "12,ab,x,y,z"].map(String::from).to_vec();
        assert_eq!(same(r"(\d+),(\w+),(.*)", &lines), (4, 0));
        assert_eq!(same(r"(?P<a>\d*),(?P<b>[a-z_]+)(?:,(?P<c>.+))?", &lines), (5, 0));
        assert_eq!(same(r"(\d+)(?:,(\w+))*", &lines), (5, 0));
        assert_eq!(same(r"(\d+|),(ab|a|_)(,x)?\b", &lines), (5, 0));
        assert_eq!(same(r"(.*?),(.*),(.*?)$", &lines), (5, 0));
        assert_eq!(same(r"(?i)(\d{2}),(AB)", &lines), (3, 0));
        assert_eq!(same(r"^(\d{1,3}?)(\d?),", &lines), (4, 0));
        assert_eq!(same(r"(\d+|ab)(,|;)?\s*(\S*)", &lines), (5, 0));
        assert_eq!(same(r"(?u)(\w+)(?s:.)", &lines), (5, 0));
    }

    #[test]
    fn what_it_leaves_to_the_engine() {
        for pattern in [r"(\p{L}+)", r"(é+)", r"(a*)*", r"(?m)^(a)$", r"(a)\1", r"(?=a)(a)", r"(a++)b", r"(\w+){20}", r"(a"] {
            assert!(Program::new(pattern).is_none(), "{pattern}");
        }
    }

    /// A pattern made to be slow is given up on, not waited for.
    #[test]
    fn a_slow_pattern_is_given_up() {
        let p = Program::new(r"(.*) (.*) (.*) (.*) (.*) (.*)x").unwrap();
        let line = "a ".repeat(60);
        assert_eq!(p.find(line.as_bytes(), &mut Scratch::default()), Found::GaveUp);
    }

    /// Every built-in format, and patterns put together at random, on
    /// lines put together at random from the pieces the patterns look for:
    /// the same groups as the engine finds, or none where it finds none.
    #[test]
    fn the_same_groups_as_the_engine() {
        let mut dice = Dice(7);
        let pieces = [
            "a", "ab", "Z", "0", "12", "2026-01-02", "12:00:01.123", " ", "  ", ",", "-", "--- ", "[", "]", "\"", ":", ": ", ".", "/", "GET", "INFO",
            "x_y", "=", "\t", "#", "<", ">", "T", "+0000",
        ];
        let lines: Vec<String> =
            (0..3000).map(|_| (0..dice.roll(16)).map(|_| pieces[dice.roll(pieces.len())]).collect::<String>()).collect();
        let (mut found, mut gave_up) = (0, 0);
        let mut both = |pattern: &str, lines: &[String]| {
            let (f, g) = same(pattern, lines);
            found += f;
            gave_up += g;
        };
        // lines of the files in git as well: the formats are made for them
        let root = env!("CARGO_MANIFEST_DIR");
        let mut real = vec![];
        for dir in ["tests/golden/inputs", "example_data"] {
            for e in std::fs::read_dir(format!("{root}/{dir}")).unwrap() {
                let path = e.unwrap().path();
                if path.metadata().unwrap().len() > 1 << 20 {
                    continue;
                }
                let Ok(text) = std::fs::read_to_string(&path) else { continue };
                real.extend(text.lines().filter(|l| l.is_ascii()).take(200).map(String::from));
            }
        }
        assert!(real.len() > 1000, "{} lines", real.len());
        let mut formats = 0;
        for f in crate::logformats::LOG_FORMATS.iter() {
            let pattern = crate::delimiter::to_rust_regex(&f.pattern);
            if Program::new(&pattern).is_some() {
                formats += 1;
                // and none of them is slow on a line that is not its own
                assert_eq!(same(&pattern, &real).1, 0, "{}", f.name);
                both(&pattern, &real);
                both(&pattern, &lines[..500]);
            }
        }
        assert!(formats * 10 >= crate::logformats::LOG_FORMATS.len() * 9, "{formats} formats");
        let atoms = [
            r"\d", r"\w", r"\S", r"\s", ".", "[a-z]", r"[^\]]", r"[^,]", "[A-Z0-9_]", " ", ",", "-", ":", r"\[", r"\]", "a", "INFO", "---", "ab", r"\.",
        ];
        let reps = ["", "", "+", "*", "?", "+?", "*?", "??", "{2}", "{1,3}", "{2,}", "{0,2}?"];
        for _ in 0..400 {
            let mut pattern = String::new();
            for _ in 0..1 + dice.roll(6) {
                let atom = |dice: &mut Dice| format!("{}{}", atoms[dice.roll(atoms.len())], reps[dice.roll(reps.len())]);
                let part = match dice.roll(8) {
                    0 => format!("(?:{}|{})", atom(&mut dice), atom(&mut dice)),
                    1 => format!("(?:{}{}){}", atom(&mut dice), atom(&mut dice), ["?", "*", "+", "{1,2}", "??"][dice.roll(5)]),
                    2 => r"\b".to_string(),
                    _ => atom(&mut dice),
                };
                pattern.push_str(&match dice.roll(3) {
                    0 => part,
                    1 => format!("({part})"),
                    _ => format!("(?P<g{}>{part})", pattern.len()),
                });
            }
            if dice.roll(6) == 0 {
                pattern.push('$');
            }
            if Program::new(&pattern).is_some() {
                both(&pattern, &lines[..600]);
            }
        }
        assert!(found > 20_000, "{found} found");
        // a pattern put together at random can be a slow one: `(?:\S+?[a-z]*)+`
        assert!(gave_up * 20 < found, "{gave_up} given up");
    }
}
