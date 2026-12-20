//! Finding bytes in a line many at a time.
//!
//! A block of bytes is compared at once, the answer is a bit for each
//! byte, and the places wanted are where the set bits are: 32 bytes a
//! block with AVX2, 16 with SSE2 (any x86-64) and with NEON (any ARM64,
//! so every Apple Silicon Mac).  Unlike a search that jumps from hit to
//! hit, it costs the same however close the hits are, which is what
//! splitting a line into cells needs.
//!
//! Each way gives the answer of the byte loop, `Level::Loop`, which is
//! also what is left to the end of the text where no whole block fits.
//! Nothing here depends on the rest of the program.

/// How the bytes are looked at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    /// A byte at a time.
    Loop,
    #[cfg(target_arch = "x86_64")]
    Sse2,
    #[cfg(target_arch = "x86_64")]
    Avx2,
    #[cfg(target_arch = "aarch64")]
    Neon,
}

impl Level {
    /// The widest this processor has.
    pub fn best() -> Level {
        #[cfg(target_arch = "x86_64")]
        return if std::arch::is_x86_feature_detected!("avx2") { Level::Avx2 } else { Level::Sse2 };
        #[cfg(target_arch = "aarch64")]
        return Level::Neon;
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        return Level::Loop;
    }

    /// Every way this processor has, the loop first.
    #[cfg(test)]
    pub fn all() -> Vec<Level> {
        let mut all = vec![Level::Loop];
        #[cfg(target_arch = "x86_64")]
        {
            all.push(Level::Sse2);
            if std::arch::is_x86_feature_detected!("avx2") {
                all.push(Level::Avx2);
            }
        }
        #[cfg(target_arch = "aarch64")]
        all.push(Level::Neon);
        all
    }
}

/// No byte: 0xFF is in no UTF-8 text.
pub const NONE: u8 = 0xFF;

/// What to look for: where `a` and `b` are, giving up at a `stop`.
#[derive(Clone, Copy, Debug)]
pub struct Marks {
    pub a: u8,
    pub b: u8,
    pub stop: u8,
}

/// A block of bytes compared at once.  The answers have a bit a byte,
/// the first byte the lowest bit.
trait Wide {
    /// Bytes in a block.
    const N: usize;
    /// The bytes that are `a` or `b`, and those that are `stop`.
    ///
    /// # Safety
    /// `N` bytes can be read from `p`, and the processor has what the
    /// block needs.
    unsafe fn marks(p: *const u8, m: Marks) -> (u32, u32);
    /// The bytes that are a space, and those that are neither a space
    /// nor a printable ASCII character.
    ///
    /// # Safety
    /// As `marks`.
    unsafe fn spaces(p: *const u8) -> (u32, u32);
}

#[cfg(target_arch = "x86_64")]
struct Avx2;

#[cfg(target_arch = "x86_64")]
impl Wide for Avx2 {
    const N: usize = 32;

    #[inline(always)]
    unsafe fn marks(p: *const u8, m: Marks) -> (u32, u32) {
        use std::arch::x86_64::*;
        // SAFETY: the caller's
        unsafe {
            let v = _mm256_loadu_si256(p as *const __m256i);
            let a = _mm256_cmpeq_epi8(v, _mm256_set1_epi8(m.a as i8));
            let b = _mm256_cmpeq_epi8(v, _mm256_set1_epi8(m.b as i8));
            let stop = _mm256_cmpeq_epi8(v, _mm256_set1_epi8(m.stop as i8));
            (_mm256_movemask_epi8(_mm256_or_si256(a, b)) as u32, _mm256_movemask_epi8(stop) as u32)
        }
    }

    #[inline(always)]
    unsafe fn spaces(p: *const u8) -> (u32, u32) {
        use std::arch::x86_64::*;
        // SAFETY: the caller's
        unsafe {
            let v = _mm256_loadu_si256(p as *const __m256i);
            let space = _mm256_set1_epi8(b' ' as i8);
            // as signed bytes, below a space is every control character
            // and every byte of a character that is not ASCII
            let other = _mm256_cmpgt_epi8(space, v);
            (_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, space)) as u32, _mm256_movemask_epi8(other) as u32)
        }
    }
}

#[cfg(target_arch = "x86_64")]
struct Sse2;

#[cfg(target_arch = "x86_64")]
impl Wide for Sse2 {
    const N: usize = 16;

    #[inline(always)]
    unsafe fn marks(p: *const u8, m: Marks) -> (u32, u32) {
        use std::arch::x86_64::*;
        // SAFETY: the caller's; every x86-64 processor has SSE2
        unsafe {
            let v = _mm_loadu_si128(p as *const __m128i);
            let a = _mm_cmpeq_epi8(v, _mm_set1_epi8(m.a as i8));
            let b = _mm_cmpeq_epi8(v, _mm_set1_epi8(m.b as i8));
            let stop = _mm_cmpeq_epi8(v, _mm_set1_epi8(m.stop as i8));
            (_mm_movemask_epi8(_mm_or_si128(a, b)) as u32, _mm_movemask_epi8(stop) as u32)
        }
    }

    #[inline(always)]
    unsafe fn spaces(p: *const u8) -> (u32, u32) {
        use std::arch::x86_64::*;
        // SAFETY: the caller's; every x86-64 processor has SSE2
        unsafe {
            let v = _mm_loadu_si128(p as *const __m128i);
            let space = _mm_set1_epi8(b' ' as i8);
            let other = _mm_cmplt_epi8(v, space);
            (_mm_movemask_epi8(_mm_cmpeq_epi8(v, space)) as u32, _mm_movemask_epi8(other) as u32)
        }
    }
}

#[cfg(target_arch = "aarch64")]
struct Neon;

#[cfg(target_arch = "aarch64")]
impl Neon {
    /// A bit a byte from a comparison's answer (every bit of a byte set,
    /// or none): NEON has no instruction for it, so each byte keeps the
    /// one bit of its place and the two halves are added up.
    #[inline(always)]
    unsafe fn bits(m: std::arch::aarch64::uint8x16_t) -> u32 {
        use std::arch::aarch64::*;
        const PLACE: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128];
        // SAFETY: PLACE is 16 bytes; every ARM64 processor has NEON
        unsafe {
            let t = vandq_u8(m, vld1q_u8(PLACE.as_ptr()));
            vaddv_u8(vget_low_u8(t)) as u32 | (vaddv_u8(vget_high_u8(t)) as u32) << 8
        }
    }
}

#[cfg(target_arch = "aarch64")]
impl Wide for Neon {
    const N: usize = 16;

    #[inline(always)]
    unsafe fn marks(p: *const u8, m: Marks) -> (u32, u32) {
        use std::arch::aarch64::*;
        // SAFETY: the caller's; every ARM64 processor has NEON
        unsafe {
            let v = vld1q_u8(p);
            let hit = vorrq_u8(vceqq_u8(v, vdupq_n_u8(m.a)), vceqq_u8(v, vdupq_n_u8(m.b)));
            (Self::bits(hit), Self::bits(vceqq_u8(v, vdupq_n_u8(m.stop))))
        }
    }

    #[inline(always)]
    unsafe fn spaces(p: *const u8) -> (u32, u32) {
        use std::arch::aarch64::*;
        // SAFETY: the caller's; every ARM64 processor has NEON
        unsafe {
            let v = vld1q_u8(p);
            let other = vorrq_u8(vcltq_u8(v, vdupq_n_u8(b' ')), vcgeq_u8(v, vdupq_n_u8(0x80)));
            (Self::bits(vceqq_u8(v, vdupq_n_u8(b' '))), Self::bits(other))
        }
    }
}

/// The bits of the bytes of a block that are before `b`, the block at `i`.
#[inline(always)]
fn inside(n: usize, i: usize, b: usize) -> u32 {
    if b - i >= 32 { u32::MAX } else { (1u32 << (b - i)) - 1 }.min(if n == 32 { u32::MAX } else { (1u32 << n) - 1 })
}

/// `marks_loop` a block at a time, while a whole block is in the text.
/// The block may run past `b`: what it finds there is not counted.
///
/// # Safety
/// `a <= b <= text.len()`, and the processor has what `W` needs.
#[inline(always)]
unsafe fn marks_wide<W: Wide>(text: &[u8], a: usize, b: usize, m: Marks, at: &mut Vec<u32>) -> bool {
    let mut i = a;
    while i < b && i + W::N <= text.len() {
        // SAFETY: the block ends inside the text
        let (hit, stop) = unsafe { W::marks(text.as_ptr().add(i), m) };
        let keep = inside(W::N, i, b);
        if stop & keep != 0 {
            return false;
        }
        let mut bits = hit & keep;
        while bits != 0 {
            at.push((i - a) as u32 + bits.trailing_zeros());
            bits &= bits - 1;
        }
        i += W::N;
    }
    marks_loop(text, a, i.min(b), b, m, at)
}

/// Where `m.a` and `m.b` are in `text[from..b]`, counted from `a`.
/// False: there is an `m.stop`.
#[inline(always)]
fn marks_loop(text: &[u8], a: usize, from: usize, b: usize, m: Marks, at: &mut Vec<u32>) -> bool {
    for (k, &c) in text[from..b].iter().enumerate() {
        if c == m.stop {
            return false;
        }
        if c == m.a || c == m.b {
            at.push((from - a + k) as u32);
        }
    }
    true
}

/// `words_loop` a block at a time.  A word starts or ends where a byte
/// is a space and the one before it is not, or the other way round: the
/// bits of the spaces, set against themselves moved up by one.
///
/// # Safety
/// As `marks_wide`.
#[inline(always)]
unsafe fn words_wide<W: Wide>(text: &[u8], a: usize, b: usize, at: &mut Vec<u32>) -> bool {
    let all = inside(W::N, 0, W::N);
    let mut i = a;
    // whether the byte before is a space: the start of the line counts
    let mut before = 1u32;
    while i < b && i + W::N <= text.len() {
        // SAFETY: the block ends inside the text
        let (space, other) = unsafe { W::spaces(text.as_ptr().add(i)) };
        let keep = inside(W::N, i, b);
        if other & keep != 0 {
            return false;
        }
        // past the end of the line is space, so a last word ends there
        let space = (space & keep) | !keep;
        let mut bits = (space ^ ((space << 1) | before)) & all;
        while bits != 0 {
            at.push((i - a) as u32 + bits.trailing_zeros());
            bits &= bits - 1;
        }
        before = (space >> (W::N - 1)) & 1;
        i += W::N;
    }
    words_loop(text, a, i.min(b), b, before != 0, at)
}

/// Where each word of `text[from..b]` starts and ends, in turn, counted
/// from `a`: the words are what stands between spaces.  `before`: whether
/// the byte before `from` is a space.  False: a byte is neither a space
/// nor a printable ASCII character.
#[inline(always)]
fn words_loop(text: &[u8], a: usize, from: usize, b: usize, mut before: bool, at: &mut Vec<u32>) -> bool {
    for (k, &c) in text[from..b].iter().enumerate() {
        if !(b' '..0x80).contains(&c) {
            return false;
        }
        let space = c == b' ';
        if space != before {
            at.push((from - a + k) as u32);
            before = space;
        }
    }
    if !before {
        at.push((b - a) as u32);
    }
    true
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn marks_avx2(text: &[u8], a: usize, b: usize, m: Marks, at: &mut Vec<u32>) -> bool {
    // SAFETY: the caller's
    unsafe { marks_wide::<Avx2>(text, a, b, m, at) }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn words_avx2(text: &[u8], a: usize, b: usize, at: &mut Vec<u32>) -> bool {
    // SAFETY: the caller's
    unsafe { words_wide::<Avx2>(text, a, b, at) }
}

/// Where `m.a` and `m.b` are in `text[a..b]`, counted from `a`, in `at`
/// (emptied first).  False: there is an `m.stop`, and `at` is of no use.
/// The bytes of the text after `b` may be read, never counted.
#[inline]
pub fn marks(level: Level, text: &[u8], a: usize, b: usize, m: Marks, at: &mut Vec<u32>) -> bool {
    assert!(a <= b && b <= text.len());
    at.clear();
    match level {
        Level::Loop => marks_loop(text, a, a, b, m, at),
        // SAFETY: a <= b <= text.len(); SSE2 is in every x86-64 processor,
        // `Level::Avx2` is given by `best` where there is AVX2, NEON is in
        // every ARM64 processor
        #[cfg(target_arch = "x86_64")]
        Level::Sse2 => unsafe { marks_wide::<Sse2>(text, a, b, m, at) },
        #[cfg(target_arch = "x86_64")]
        Level::Avx2 => unsafe { marks_avx2(text, a, b, m, at) },
        #[cfg(target_arch = "aarch64")]
        Level::Neon => unsafe { marks_wide::<Neon>(text, a, b, m, at) },
    }
}

/// Where each word of `text[a..b]` starts and ends, in turn, counted from
/// `a`, in `at` (emptied first): the words are what stands between
/// spaces.  False: the line has a byte that is neither a space nor a
/// printable ASCII character (a tab, a character that is not ASCII), and
/// `at` is of no use.
#[inline]
pub fn words(level: Level, text: &[u8], a: usize, b: usize, at: &mut Vec<u32>) -> bool {
    assert!(a <= b && b <= text.len());
    at.clear();
    match level {
        Level::Loop => words_loop(text, a, a, b, true, at),
        // SAFETY: as in `marks`
        #[cfg(target_arch = "x86_64")]
        Level::Sse2 => unsafe { words_wide::<Sse2>(text, a, b, at) },
        #[cfg(target_arch = "x86_64")]
        Level::Avx2 => unsafe { words_avx2(text, a, b, at) },
        #[cfg(target_arch = "aarch64")]
        Level::Neon => unsafe { words_wide::<Neon>(text, a, b, at) },
    }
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

    /// Text of `n` bytes, mostly letters, with the bytes that matter
    /// often enough that most blocks have some.
    fn text(dice: &mut Dice, n: usize, plain: bool) -> Vec<u8> {
        let rare: &[u8] = if plain { b" " } else { b"\t\"\xc3\xa9\x1f\x7f" };
        (0..n)
            .map(|_| match dice.roll(40) {
                0..=7 => b' ',
                8..=13 => b',',
                14 => rare[dice.roll(rare.len())],
                15 => b'"',
                k => b'a' + (k as u8 % 26),
            })
            .collect()
    }

    /// Every way finds what the loop finds, wherever the line starts and
    /// ends against the blocks and against the end of the text.
    #[test]
    fn every_way_finds_what_the_loop_finds() {
        let mut dice = Dice(7);
        let sets = [
            Marks { a: b',', b: b'"', stop: b'\t' },
            Marks { a: b',', b: b',', stop: NONE },
            Marks { a: b' ', b: b' ', stop: b'"' },
            Marks { a: b'\t', b: b'\t', stop: NONE },
        ];
        let (mut want, mut got) = (vec![], vec![]);
        let (mut lines, mut stopped) = (0, 0);
        for round in 0..400 {
            let n = 1 + dice.roll(200);
            let t = text(&mut dice, n, round % 3 == 0);
            for _ in 0..40 {
                let a = dice.roll(t.len() + 1);
                let b = a + dice.roll(t.len() - a + 1);
                for m in sets {
                    let ok = marks(Level::Loop, &t, a, b, m, &mut want);
                    lines += 1;
                    stopped += !ok as usize;
                    for level in Level::all() {
                        assert_eq!(marks(level, &t, a, b, m, &mut got), ok, "{level:?} {m:?} {a}..{b} of {:?}", String::from_utf8_lossy(&t));
                        if ok {
                            assert_eq!(got, want, "{level:?} {m:?} {a}..{b} of {:?}", String::from_utf8_lossy(&t));
                        }
                    }
                }
                let ok = words(Level::Loop, &t, a, b, &mut want);
                lines += 1;
                stopped += !ok as usize;
                for level in Level::all() {
                    assert_eq!(words(level, &t, a, b, &mut got), ok, "{level:?} words {a}..{b} of {:?}", String::from_utf8_lossy(&t));
                    if ok {
                        assert_eq!(got, want, "{level:?} words {a}..{b} of {:?}", String::from_utf8_lossy(&t));
                    }
                }
            }
        }
        // both answers were tried, many times
        assert!(stopped > 1000 && lines - stopped > 1000, "{stopped} of {lines}");
        assert!(Level::all().len() > 1 || !cfg!(any(target_arch = "x86_64", target_arch = "aarch64")));
    }

    #[test]
    fn the_loop_finds_the_marks_and_the_words() {
        let t = b"ab,c\"d,,e";
        let mut at = vec![];
        assert!(marks(Level::Loop, t, 0, t.len(), Marks { a: b',', b: b'"', stop: b'\t' }, &mut at));
        assert_eq!(at, [2, 4, 6, 7]);
        assert!(marks(Level::Loop, t, 3, 8, Marks { a: b',', b: b',', stop: NONE }, &mut at));
        assert_eq!(at, [3, 4]);
        assert!(!marks(Level::Loop, t, 0, t.len(), Marks { a: b',', b: b',', stop: b'"' }, &mut at));
        // a stop after the end of the line is not one
        assert!(marks(Level::Loop, t, 0, 4, Marks { a: b',', b: b',', stop: b'"' }, &mut at));

        let t = b"  one two   three ";
        assert!(words(Level::Loop, t, 0, t.len(), &mut at));
        assert_eq!(at, [2, 5, 6, 9, 12, 17]);
        // a word that the line ends in, and a line that starts in one
        assert!(words(Level::Loop, t, 3, 8, &mut at));
        assert_eq!(at, [0, 2, 3, 5]);
        assert!(words(Level::Loop, b"", 0, 0, &mut at) && at.is_empty());
        assert!(words(Level::Loop, b"   ", 0, 3, &mut at) && at.is_empty());
        assert!(!words(Level::Loop, b"a\tb", 0, 3, &mut at));
        assert!(!words(Level::Loop, "a \u{e9}".as_bytes(), 0, 4, &mut at));
        // a block as long as the line: the last word ends at its end
        for level in Level::all() {
            let t = [b"a ".repeat(15), b"zz".to_vec(), b" tail of the text to read into".to_vec()].concat();
            assert!(words(level, &t, 0, 32, &mut at), "{level:?}");
            assert_eq!(at.len(), 32, "{level:?}");
            assert_eq!(at[30..], [30, 32], "{level:?}");
            assert!(words(level, &t, 0, 16, &mut at), "{level:?}");
            assert_eq!(at[14..], [14, 15], "{level:?}");
        }
    }
}
