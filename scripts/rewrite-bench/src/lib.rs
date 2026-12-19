//! The Rust snippets of docs/rust-rewrite.md, with a harness that runs each
//! a few times and prints the best.
//!
//!     python gen.py 1000000 > big.csv
//!     cargo run --release --bin mi -- big.csv        (mimalloc)
//!     cargo run --release --bin sys -- big.csv       (the system allocator)
//!     RAYON_NUM_THREADS=1 cargo run --release --bin mi -- big.csv par
use rayon::prelude::*;
use std::time::Instant;

// ---- cells as objects: what the Python list of lists is, written in Rust
pub fn objects(lines: &[&str]) -> Vec<Vec<String>> {
    lines.iter().map(|l| l.split(',').map(str::to_string).collect()).collect()
}

// ---- cells as ranges of the text they were read from
#[derive(Clone, Copy)]
pub struct Cell {
    pub start: u32,
    pub len: u32,
}

pub fn ranges(text: &str, lines: &[&str]) -> Vec<Cell> {
    let mut cells = Vec::with_capacity(lines.len() * 8);
    for line in lines {
        let base = line.as_ptr() as usize - text.as_ptr() as usize;
        let mut start = 0;
        for comma in memchr::memchr_iter(b',', line.as_bytes()) {
            cells.push(Cell { start: (base + start) as u32, len: (comma - start) as u32 });
            start = comma + 1;
        }
        cells.push(Cell { start: (base + start) as u32, len: (line.len() - start) as u32 });
    }
    cells
}

/// The same with a plain loop over the bytes.
pub fn ranges_loop(text: &str, lines: &[&str]) -> Vec<Cell> {
    let mut cells = Vec::with_capacity(lines.len() * 8);
    for line in lines {
        let base = line.as_ptr() as usize - text.as_ptr() as usize;
        let mut start = 0;
        for (i, &b) in line.as_bytes().iter().enumerate() {
            if b == b',' {
                cells.push(Cell { start: (base + start) as u32, len: (i - start) as u32 });
                start = i + 1;
            }
        }
        cells.push(Cell { start: (base + start) as u32, len: (line.len() - start) as u32 });
    }
    cells
}

/// The same on every core: each thread fills a list of its own, and the
/// lists are joined in order.
pub fn ranges_par(text: &str, lines: &[&str]) -> Vec<Cell> {
    let chunks: Vec<Vec<Cell>> = lines.par_chunks(16_384).map(|chunk| ranges(text, chunk)).collect();
    let mut cells = Vec::with_capacity(lines.len() * 8);
    for mut c in chunks {
        cells.append(&mut c);
    }
    cells
}

pub fn cell<'a>(text: &'a str, cells: &[Cell], row: usize, col: usize) -> &'a str {
    let c = cells[row * 8 + col];
    &text[c.start as usize..(c.start + c.len) as usize]
}

// ---- finding bytes
pub fn count_loop(hay: &[u8], needle: u8) -> usize {
    let mut n = 0;
    let mut i = 0;
    while i < hay.len() {
        if hay[i] == needle {
            n += 1;
            // a real reader does something here, so the loop is not one
            // the compiler can turn into SIMD by itself
            std::hint::black_box(i);
        }
        i += 1;
    }
    n
}

pub fn count_memchr(hay: &[u8], needle: u8) -> usize {
    memchr::memchr_iter(needle, hay).map(|i| std::hint::black_box(i)).count()
}

pub fn find_naive(hay: &[u8], needle: &[u8]) -> usize {
    hay.windows(needle.len()).filter(|w| *w == needle).count()
}

pub fn find_memmem(hay: &[u8], needle: &[u8]) -> usize {
    memchr::memmem::find_iter(hay, needle).count()
}

// ---- sort
pub fn keys(text: &str, cells: &[Cell], col: usize, par: bool) -> Vec<f64> {
    let n = cells.len() / 8;
    let key = |row| cell(text, cells, row, col).parse::<f64>().unwrap_or(f64::NAN);
    if par { (0..n).into_par_iter().map(key).collect() } else { (0..n).map(key).collect() }
}

pub fn sort_rows(keys: &[f64], par: bool) -> Vec<u32> {
    let mut order: Vec<u32> = (0..keys.len() as u32).collect();
    let by_key = |a: &u32, b: &u32| keys[*a as usize].total_cmp(&keys[*b as usize]);
    if par { order.par_sort_by(by_key) } else { order.sort_by(by_key) }
    order
}

// ---- streaming: new rows into a sorted view
pub fn merge_in(order: &[u32], keys: &[f64], new: &mut Vec<u32>) -> Vec<u32> {
    new.sort_by(|a, b| keys[*a as usize].total_cmp(&keys[*b as usize]));
    let mut out = Vec::with_capacity(order.len() + new.len());
    let mut old = order.iter().copied().peekable();
    for &row in new.iter() {
        while let Some(&o) = old.peek() {
            if keys[o as usize] > keys[row as usize] {
                break;
            }
            out.push(o);
            old.next();
        }
        out.push(row);
    }
    out.extend(old);
    out
}

// ---- search and filter
pub fn matching_rows(text: &str, cells: &[Cell], re: &regex::Regex, col: Option<usize>, par: bool) -> Vec<u32> {
    let n = cells.len() / 8;
    let hit = |row: &u32| match col {
        Some(c) => re.is_match(cell(text, cells, *row as usize, c)),
        None => (0..8).any(|c| re.is_match(cell(text, cells, *row as usize, c))),
    };
    if par { (0..n as u32).into_par_iter().filter(hit).collect() } else { (0..n as u32).filter(hit).collect() }
}

// ---- a pass over every cell
pub fn widest(cells: &[Cell]) -> [u32; 8] {
    let mut widths = [0u32; 8];
    for row in cells.chunks_exact(8) {
        for (w, c) in widths.iter_mut().zip(row) {
            *w = (*w).max(c.len);
        }
    }
    widths
}

/// The same over cells that are objects: the lengths of each row are in a
/// block of its own.
pub fn widest_objects(rows: &[Vec<String>]) -> [u32; 8] {
    let mut widths = [0u32; 8];
    for row in rows {
        for (w, c) in widths.iter_mut().zip(row) {
            *w = (*w).max(c.len() as u32);
        }
    }
    widths
}

// ---- group
pub fn group_std<'a>(text: &'a str, cells: &[Cell], col: usize) -> usize {
    let mut counts: std::collections::HashMap<&str, u32> = Default::default();
    for row in 0..cells.len() / 8 {
        *counts.entry(cell(text, cells, row, col)).or_default() += 1;
    }
    counts.len()
}

pub fn group_ahash<'a>(text: &'a str, cells: &[Cell], col: usize) -> usize {
    let mut counts: ahash::AHashMap<&str, u32> = Default::default();
    for row in 0..cells.len() / 8 {
        *counts.entry(cell(text, cells, row, col)).or_default() += 1;
    }
    counts.len()
}

// ---- harness
pub fn best<T>(name: &str, runs: usize, mut f: impl FnMut() -> T) -> T {
    let mut best = f64::MAX;
    let mut out = None;
    for _ in 0..runs {
        drop(out.take());
        let t = Instant::now();
        let v = f();
        best = best.min(t.elapsed().as_secs_f64() * 1000.0);
        out = Some(v);
    }
    println!("{name:<44} {best:>9.1} ms");
    out.unwrap()
}

pub fn rss_mb() -> f64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    let kb: f64 = s.lines().find(|l| l.starts_with("VmRSS:")).unwrap().split_whitespace().nth(1).unwrap().parse().unwrap();
    kb / 1024.0
}

pub fn run(alloc: &str) {
    let args: Vec<String> = std::env::args().collect();
    let text = std::fs::read_to_string(&args[1]).unwrap();
    let what = args.get(2).map(String::as_str).unwrap_or("all");
    let lines: Vec<&str> = text.lines().skip(1).collect();
    let threads = rayon::current_num_threads();
    let on = |w: &str| what == "all" || what == w;
    println!("-- {alloc} allocator, {threads} threads, {} rows", lines.len());
    if on("objects") {
        let before = rss_mb();
        let rows = best("cells as objects (Vec<Vec<String>>)", 5, || objects(&lines));
        println!("{:<44} {:>9.0} MB", "  memory held", rss_mb() - before);
        let t = Instant::now();
        drop(rows);
        println!("{:<44} {:>9.1} ms", "  freeing them", t.elapsed().as_secs_f64() * 1000.0);
    }
    if on("ranges") {
        let before = rss_mb();
        let cells = best("cells as ranges, memchr", 5, || ranges(&text, &lines));
        println!("{:<44} {:>9.0} MB", "  memory held", rss_mb() - before);
        let t = Instant::now();
        drop(cells);
        println!("{:<44} {:>9.1} ms", "  freeing them", t.elapsed().as_secs_f64() * 1000.0);
        best("cells as ranges, byte loop", 5, || ranges_loop(&text, &lines));
    }
    if on("par") {
        best(&format!("cells as ranges, {threads} threads"), 9, || ranges_par(&text, &lines));
    }
    if on("bytes") {
        let b = text.as_bytes();
        let a = best("count newlines, byte loop", 5, || count_loop(b, b'\n'));
        let c = best("count newlines, memchr", 5, || count_memchr(b, b'\n'));
        assert_eq!(a, c);
        let a = best("count commas, byte loop", 5, || count_loop(b, b','));
        let c = best("count commas, memchr", 5, || count_memchr(b, b','));
        assert_eq!(a, c);
        let a = best("find name0012, window loop", 5, || find_naive(b, b"name0012"));
        let c = best("find name0012, memmem", 5, || find_memmem(b, b"name0012"));
        assert_eq!(a, c);
    }
    let cells = ranges_par(&text, &lines);
    if on("sort") {
        for par in [false, true] {
            let t = if par { threads } else { 1 };
            let k = best(&format!("sort keys (parse amount), {t} threads"), 5, || keys(&text, &cells, 4, par));
            let o = best(&format!("sort row numbers by key, {t} threads"), 5, || sort_rows(&k, par));
            assert!(o.windows(2).all(|w| k[w[0] as usize] <= k[w[1] as usize]));
        }
    }
    if on("merge") {
        let k = keys(&text, &cells, 4, true);
        let first = k.len() - 5_000;
        let order = {
            let mut o: Vec<u32> = (0..first as u32).collect();
            o.par_sort_by(|a, b| k[*a as usize].total_cmp(&k[*b as usize]));
            o
        };
        let all = best("5,000 new rows: sort everything again", 5, || {
            let mut o: Vec<u32> = (0..k.len() as u32).collect();
            o.sort_by(|a, b| k[*a as usize].total_cmp(&k[*b as usize]));
            o
        });
        let merged = best("5,000 new rows: sort them, merge", 5, || {
            let mut new: Vec<u32> = (first as u32..k.len() as u32).collect();
            merge_in(&order, &k, &mut new)
        });
        assert!(all == merged);
    }
    if on("search") {
        let re = regex::Regex::new("name0012").unwrap();
        for par in [false, true] {
            let t = if par { threads } else { 1 };
            let m = best(&format!("search every cell for name0012, {t} threads"), 5, || matching_rows(&text, &cells, &re, None, par));
            std::hint::black_box(m.len());
        }
        let re = regex::Regex::new("^err").unwrap();
        for par in [false, true] {
            let t = if par { threads } else { 1 };
            let m = best(&format!("filter status by ^err, {t} threads"), 5, || matching_rows(&text, &cells, &re, Some(6), par));
            std::hint::black_box(m.len());
        }
    }
    if on("widths") {
        let w = best("widest cell of each column", 9, || widest(std::hint::black_box(&cells)));
        let rows = objects(&lines);
        let o = best("widest cell of each column, cells as objects", 9, || widest_objects(std::hint::black_box(&rows)));
        assert_eq!(w, o);
        println!("  {w:?}");
    }
    if on("group") {
        let a = best("group by city, std HashMap (SipHash)", 5, || group_std(&text, &cells, 3));
        let b = best("group by city, ahash", 5, || group_ahash(&text, &cells, 3));
        assert_eq!(a, b);
        best("group by name (1M distinct), std HashMap", 5, || group_std(&text, &cells, 1));
        best("group by name (1M distinct), ahash", 5, || group_ahash(&text, &cells, 1));
    }
}
