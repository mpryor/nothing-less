# What made the Rust rewrite fast

nless 1.x was written in Python, on [Textual](https://textual.textualize.io/). nless 2.0 is the same program written again in Rust. On a CSV file of a million rows, the same actions now take between 13 and 620 times less time:

| Action on 1,000,000 rows (83 MB) | Python 1.18.0 | Rust 2.0 | Times faster |
|---|---:|---:|---:|
| First rows on screen | 677 ms | 19 ms | 36 |
| Every row loaded | 4,647 ms | 70 ms | 66 |
| Sort by a text column | 7,375 ms | 548 ms | 13 |
| Sort by a number column | 5,795 ms | 112 ms | 52 |
| Search every cell for `name0012` | 10,464 ms | 17 ms | 620 |
| Filter a column by `^err` | 5,813 ms | 267 ms | 22 |
| Group the 250,000 rows left by a column | 3,072 ms | 24 ms | 128 |
| `nless --version` | 271 ms | 1.4 ms | 190 |

The Rust column is the release build of this repository as it is now. 2.0.0-rc.1, as published, does not have the changes described in section 7. Before them every row was loaded in 141 ms and the search took 106 ms. The other figures were within a few percent of these.

This page takes that gain apart. Each technique below has a short piece of Python and a short piece of Rust that do the same job, and the time each took on the same machine. The code is in [`scripts/rewrite-bench`](https://github.com/mpryor/nothing-less/tree/main/scripts/rewrite-bench), so every number here can be measured again.

The short version, with the largest gains first:

1. **The Python version was slow between its fast parts.** `str.split`, `sorted` and `re` run as compiled C, and are within 20 times of one Rust thread, the sort within 1.3 times. The Python bytecode that runs for each row and each cell around them is 30 to 60 times slower than the same loop compiled.
2. **A cell is a range of the text, not an object.** Splitting a million lines into Python lists of strings takes 923 ms and 597 MB. Recording where each cell starts and ends takes 45 ms and 62 MB. Written in Rust with Python's layout, the split takes 371 ms, so most of this gain comes from the layout and not from the language.
3. **Each action does only its own work.** A search in 1.x also sorted every row again, and a new batch of lines on a sorted stream sorted everything again. In 2.0 a search only searches, and 5,000 new rows are merged into a sorted million in 5 ms.
4. **Every core is used.** Python threads made the split slower. In Rust the same step on 8 cores is 3.5 times faster, and the actions in the table above gain 1.3 to 5 times from the 8 cores.
5. **Memory is managed at compile time.** Python's cyclic garbage collector alone was 63% of the split. In Rust a different allocator ([mimalloc](https://github.com/microsoft/mimalloc)) nearly halves the sort by a text column.
6. **SIMD pays when it takes the text a block at a time.** Looking for the next comma with `memchr` is no faster than a byte loop, because the commas are ten bytes apart. Comparing 32 bytes at once and reading off every comma in them is nearly 4 times faster. That, and keeping the lines as one text from the reader on, took the load from 141 ms to 70 ms. A search for plain text in one pass over that text went from 106 ms to 17 ms. Lines cut by a regex or read as JSON gained 4 to 26 times from something else: code written for that one job, with the library kept for the lines it is not sure of.
7. **There is no interpreter to start.** Python needs 270 ms to import the app before it reads a byte.

## How it was measured

Everything ran on one machine: an Intel i7-9700K (8 cores), 15 GB of memory, Linux under WSL2, Python 3.13.6 and the release build of nless 2.0.

The file has a million rows of eight columns: a row number, a name, a department, a city, an amount, a date, a status and a note. `scripts/rewrite-bench/gen.py` writes it.

Both versions were timed inside the app, without a terminal. The Rust figures come from its own speed test (`src/perf_tests.rs`), which sends key presses to the app. The Python figures come from `py_app.py`, which runs the same steps through Textual's test pilot and waits for each result to show. Each figure is the best of two runs for Python and of three or more for Rust. They barely moved between runs, with two exceptions in the Rust version: the first rows came after 13 to 23 ms (19 is the usual figure), and one load in eight took 160 ms where the others took 70 to 79.

Neither version draws rows that are off screen, so none of these times is drawing time.

The gain is there without the interface too. This is `--no-tui`, which reads the file and writes the result to another file:

| `nless --no-tui` on the same file | Python 1.18.0 | Rust 2.0 |
|---|---:|---:|
| Every row | 7.6 s | 0.56 s |
| Sorted by amount | 11.0 s | 1.24 s |
| Rows with status `error` | 5.90 s | 0.42 s |
| Grouped by department | 4.76 s | 0.36 s |

And on a stream. Each version was given 300,000 rows, then 200,000 more over 4 seconds, which is 50,000 lines a second:

- **Python 1.18.0, plain view:** the 200,000 lines were all shown 7.1 s after the first of them was sent.
- **Python 1.18.0, view sorted by amount:** all shown after 111.6 s.
- **Rust 2.0, with a sorted, a filtered and a grouped view all kept current:** 0.20 s of work for each second of input. The slowest batch of 5,000 lines took 82 ms.

## Where the Python version spent its time

1.x was not a careless program. It sorted row numbers by keys made once, kept parsed rows and column widths between actions, and joined streaming updates together. What was left was the cost of Python itself, and of one design decision.

**The cost of Python.** This is the profile of the plain `--no-tui` run. The profiler slows the run from 7.7 s to 18.2 s, so read the shares, not the seconds:

| Where | Calls | Time in the function itself |
|---|---:|---:|
| The loop over the lines | 1 | 3.9 s |
| `split_line`, which splits one line | 1,000,001 | 3.8 s |
| A check of each cell, with `any()` and a generator | 1,000,001 (9,000,000 steps) | 3.5 s |
| `csv.writer.writerow` | 1,000,001 | 1.6 s |
| `str.strip` | 10,000,000 | 1.3 s |
| `str.replace` | 8,000,000 | 1.2 s |
| `len` | 10,000,000 | 0.8 s |
| **`str.split`** | **1,000,000** | **0.6 s** |

The split that does the real work is 3% of the profile. Timed alone (section 2) it takes 0.3 to 0.9 s of the 7.7 s run, 12% at most. The rest is the interpreter going from one small C function to the next, tens of millions of times.

**The design decision.** In 1.x every action ran the whole chain again: filter, time window, groups, column types, sort, put the cells in display order, mark the search matches, measure the columns. Looking at the app's stack every 5 ms during each step shows what that cost:

| Step | Where the samples were |
|---|---|
| Sort by a text column | making sort keys 41%, putting cells in display order 31%, the rest of the chain 18%, the sort itself 10% |
| Sort by a number column | making sort keys 52%, putting cells in display order 33%, the sort itself 15% |
| Search | marking the matches 40%, making sort keys again 33%, putting cells in display order 19%, sorting again 8% |

Sixty percent of a search went on sorting and ordering rows that the search had not changed. That part is not Python's fault, and a Python version that kept the sorted order between actions would have been faster. The snippets below show how much of the gap is left when Python does each job in the best way it has.

## About the snippets

The Python snippets start from `lines`, a list of the million lines without the header. The Rust snippets start from `text`, the whole file as one `&str`, and `lines`, a `Vec<&str>` of slices of it. Times are the best of three to nine runs.

## 1. Loops are compiled

The job: find the widest cell of each column, which a pager needs to lay out a table. It is the simplest loop over every cell there is.

```python
def widest(rows):                      # rows: list[list[str]]
    widths = [0] * 8
    for row in rows:
        for i, cell in enumerate(row):
            n = len(cell)
            if n > widths[i]:
                widths[i] = n
    return widths
```

```rust
#[derive(Clone, Copy)]
pub struct Cell {
    pub start: u32,
    pub len: u32,
}

pub fn widest(cells: &[Cell]) -> [u32; 8] {      // 8 cells for each row
    let mut widths = [0u32; 8];
    for row in cells.chunks_exact(8) {
        for (w, c) in widths.iter_mut().zip(row) {
            *w = (*w).max(c.len);
        }
    }
    widths
}
```

| Widest cell of each of 8 columns, 1,000,000 rows | Time |
|---|---:|
| Python, the loop above | 515 ms |
| Python, `max(map(len, column))` for each column, columns already built | 239 ms |
| Rust, the same loop over `Vec<Vec<String>>` (Python's layout), system allocator | 18.1 ms |
| Rust, the same loop over `Vec<Vec<String>>`, mimalloc | 9.0 ms |
| Rust, over ranges, as above | 3.8 ms |

Python spends about 64 ns on each cell: it fetches the next object, calls `len`, makes an integer object for the answer, compares, and adjusts reference counts along the way. Moving the loop into C with `max(map(len, …))` halves that, and needs the table turned on its side first, which takes another 480 ms.

The Rust loop compiles to a few instructions for each cell. Over ranges it reads 64 MB of memory from start to end, and takes about as long as reading that much memory takes. Over objects it is 2 to 5 times slower, because each row's strings are somewhere else in memory. Where they are depends on the allocator that placed them, so the allocator changes the time of a loop that allocates nothing.

This one loop holds two separate gains: 30 to 60 times from compiling it, and 2 to 5 times from the layout.

## 2. A cell is a range, not an object

The job: split a million lines into cells.

```python
def split_rows(lines):
    return [line.split(",") for line in lines]
```

The same in Rust with the same layout, one string for each cell and one list for each row:

```rust
pub fn objects(lines: &[&str]) -> Vec<Vec<String>> {
    lines.iter().map(|l| l.split(',').map(str::to_string).collect()).collect()
}
```

And what nless 2.0 does: keep the text once, and record where each cell is.

```rust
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

pub fn cell<'a>(text: &'a str, cells: &[Cell], row: usize, col: usize) -> &'a str {
    let c = cells[row * 8 + col];
    &text[c.start as usize..(c.start + c.len) as usize]
}
```

| Split 1,000,000 lines into 8,000,000 cells | Time | Memory held | Time to free it |
|---|---:|---:|---:|
| Python, list of lists of `str` | 923 ms | 597 MB | 106 ms |
| Python, the same with the garbage collector off | 340 ms | 597 MB | |
| Python, with the strip and tab replacement 1.x did on each cell | 1,585 ms | | |
| Rust, `Vec<Vec<String>>`, system allocator | 371 ms | 465 MB | 158 ms |
| Rust, `Vec<Vec<String>>`, mimalloc | 204 ms | 294 MB | 47 ms |
| Rust, ranges | 45 ms | 62 MB | 0.1 ms |
| Rust, ranges, the commas found 32 bytes at a time (section 7) | 17 ms | 62 MB | |
| Rust, ranges, 8 threads (section 4) | 13 ms | | |

Two things stand out.

Rust with Python's layout is not much faster than Python. `str.split` is C. With the collector off, Python's split takes 340 ms, and Rust's takes 371 ms with the system allocator. Nine million allocations cost about the same in any language.

The layout is the gain. A Python `str` has a 40-byte header in front of its characters, and the cells here average 9 characters, so the table takes 75 bytes for each cell: 597 MB for an 83 MB file. A range is 8 bytes, and all eight million of them are in one block of memory that is asked for once and freed once.

Python cannot use this layout. A slice of a `str` is always a new object, so reading a cell from a range would create the object the range was meant to avoid. Finding the commas one at a time from Python takes 705 ms, where `split` takes 340. In Python the fastest layout is the one that keeps the work inside C the longest. In Rust, `&text[a..b]` is a pointer and a length that copies nothing, and the compiler checks that it is not used after the text is gone.

In nless itself ([`src/store.rs`](https://github.com/mpryor/nothing-less/blob/main/src/store.rs)):

- The lines of an input are kept once, in one `String` that only grows.
- A cell is `CellRef { start: u32, len: u32 }`, counted from the start of its line.
- A cell that is not a piece of its line (a quoted CSV field with `""` in it, a value taken from JSON) goes in a side list, and the top bit of `start` says so.
- What a buffer shows is a `Vec<u32>` of row numbers. A filter that keeps 250,000 rows of a million allocates 1 MB. A sort moves row numbers. Neither copies a cell.

**The same goes for the lines.** Before there are cells there are lines, and the first thing any reader makes of a file is a list of them:

```rust
pub fn lines_owned(bytes: &[u8]) -> Vec<String> {
    let mut lines = Vec::new();
    let mut start = 0;
    for end in memchr::memchr_iter(b'\n', bytes) {
        lines.push(std::str::from_utf8(&bytes[start..end]).unwrap().to_string());
        start = end + 1;
    }
    lines
}
```

That is an allocation and a UTF-8 check for each line. The other way is the layout of the cells again: the lines end to end in one `String`, and a list of where each starts. The bytes are checked as UTF-8 once.

```rust
pub fn lines_block(bytes: &[u8]) -> (String, Vec<usize>) {
    let text = std::str::from_utf8(bytes).unwrap();
    let mut all = String::with_capacity(bytes.len());
    let mut starts = Vec::new();
    let mut start = 0;
    for end in memchr::memchr_iter(b'\n', bytes) {
        starts.push(all.len());
        all.push_str(&text[start..end]);
        start = end + 1;
    }
    (all, starts)
}
```

| 83 MB of bytes into 1,000,000 lines | Time | Memory held |
|---|---:|---:|
| Python, `data.decode().split("\n")` | 84 ms | 131 MB |
| Rust, `Vec<String>`, system allocator | 51 ms | 116 MB |
| Rust, `Vec<String>`, mimalloc | 38 ms | 116 MB |
| Rust, one `String` and the starts | 17 ms | 90 MB |

At first nless kept the lines as one text in the store, but its reader thread still made a `String` for each line, and the UI thread copied each one into the store. Now the reader sends a block of text with its line starts ([`Block` in `src/input.rs`](https://github.com/mpryor/nothing-less/blob/main/src/input.rs)), and the store takes it with one copy. In the app the load went from 99 ms to 70 ms.

## 3. Memory is managed at compile time

**The cyclic collector.** The second row of the table above is the same Python code with the collector off:

```python
import gc

gc.disable()
rows = [line.split(",") for line in lines]     # 340 ms, was 923 ms
gc.enable()
```

CPython frees most objects by counting the references to them. For objects that refer to each other in a circle it also runs a collector, which starts whenever 2,000 more container objects have been made than freed. Making a million lists starts it hundreds of times, and each time it walks lists that are all still in use. That was 63% of the split. Turning it off around a load is something Python allows, and 1.x did not do it.

**Reference counts.** Every time Python code touches a cell it adds one to a counter in the object's header, and later takes it off again. Reading a table therefore writes to memory all over the heap. In Rust, who owns what is settled when the program is compiled, so reading a cell writes nothing.

**Freeing.** Dropping the Python table takes 106 ms, because nine million objects are freed one at a time. Dropping eight million ranges is one call.

**The allocator.** Not everything in nless is a range. A sort by a text column makes a small list for each row (the name cut into text and number parts, so that `name2` sorts before `name10`), on every core at once. This is where the allocator matters, and changing it is two lines:

```rust
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
```

| nless 2.0 on 1,000,000 rows | System allocator | mimalloc |
|---|---:|---:|
| Every row loaded | 75 ms | 70 ms |
| Sort by a text column | 996 ms | 548 ms |
| Sort by a number column | 181 ms | 112 ms |
| Search | 17 ms | 17 ms |
| Filter | 286 ms | 267 ms |
| 50,000 streamed lines | 212 ms | 201 ms |

It nearly halves the step that allocates the most, and does nothing for the search, which allocates almost nothing. It matters less for the load than it did before the changes of section 7, when it was the difference between 173 ms and 141: the load no longer makes a `String` for each line or a list for each row.

## 4. Every core is used

The same split, in parallel. In Python:

```python
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor

def chunks(lines, size=16_384):
    return [lines[i : i + size] for i in range(0, len(lines), size)]

parts = chunks(lines)

with ThreadPoolExecutor(8) as pool:
    rows = list(pool.map(split_rows, parts))

with ProcessPoolExecutor(8) as pool:
    rows = list(pool.map(split_rows, parts))
```

In Rust, with [rayon](https://github.com/rayon-rs/rayon):

```rust
use rayon::prelude::*;

pub fn ranges_par(text: &str, lines: &[&str]) -> Vec<Cell> {
    let chunks: Vec<Vec<Cell>> = lines.par_chunks(16_384).map(|chunk| ranges(text, chunk)).collect();
    let mut cells = Vec::with_capacity(lines.len() * 8);
    for mut c in chunks {
        cells.append(&mut c);
    }
    cells
}
```

| Split 1,000,000 lines | Time |
|---|---:|
| Python, 1 thread | 920 ms |
| Python, 8 threads | 1,086 ms |
| Python, 8 processes | 1,113 ms |
| Rust ranges, 1 thread | 45 ms |
| Rust ranges, 8 threads | 13 ms |

Python threads take turns: only the one holding the interpreter's lock runs Python code, so eight of them are slower than one. Processes do run at once, but each sends its lists back to the parent as bytes, and the parent builds the objects again. (Python 3.13 has an experimental build without the lock. It was not measured here.)

In Rust each thread fills a list of its own, from text that all of them only read. The compiler checks that: if the closure tried to change something the threads share, the program would not compile.

Eight cores do not give 8 times. This is nless 2.0 with rayon held to fewer threads:

| Threads | Load | Sort by text | Sort by number | Search | Filter | Group |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 113 ms | 1,567 ms | 421 ms | 85 ms | 347 ms | 61 ms |
| 2 | 87 ms | 995 ms | 247 ms | 44 ms | 313 ms | 59 ms |
| 4 | 80 ms | 682 ms | 149 ms | 24 ms | 284 ms | 41 ms |
| 8 | 70 ms | 548 ms | 112 ms | 17 ms | 267 ms | 24 ms |
| Python 1.18.0 | 4,647 ms | 7,375 ms | 5,795 ms | 10,464 ms | 5,813 ms | 3,072 ms |

The cores give between 1.3 times (the filter) and 5 times (the search). On a single core the Rust version is still 5 to 120 times faster than the Python one.

## 5. Sort row numbers by keys made once

Both versions sort the same way: make one key for each row, then sort a list of row numbers by key. The rows themselves never move.

```python
keys = [float(r[4]) for r in rows]
order = sorted(range(len(rows)), key=keys.__getitem__)
```

```rust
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
```

| Sort 1,000,000 rows by amount | Make the keys | Sort the row numbers |
|---|---:|---:|
| Python | 102 ms | 208 ms |
| Rust, 1 thread | 20 ms | 167 ms |
| Rust, 8 threads | 4.4 ms | 28 ms |

On one thread Rust's sort is hardly faster than Python's. Python's `sorted` is C, and it has a fast path for a list of floats. The gain is in making the keys without an object for each (5 times) and in using every core (6 times for the sort), which in Rust is the difference between `sort_by` and `par_sort_by`.

This snippet takes 310 ms in Python, and the same sort in the 1.x app took 5.8 s. The difference is the chain described above: a general key function called for each cell, and every row put in display order again afterwards.

## 6. A stream does only the new work

The job: a view of 995,000 rows is sorted, and 5,000 more arrive.

```rust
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
```

The same merge in Python:

```python
def merge_in(order, keys, new):
    new = sorted(new, key=keys.__getitem__)
    out, i = [], 0
    for row in new:
        k = keys[row]
        while i < len(order) and keys[order[i]] <= k:
            out.append(order[i])
            i += 1
        out.append(row)
    out.extend(order[i:])
    return out
```

| 5,000 new rows into 995,000 sorted ones | Python | Rust |
|---|---:|---:|
| Sort all of them again | 204 ms | 170 ms |
| Sort the new ones, then merge | 337 ms | 4.9 ms |
| Find each one's place with `bisect` and insert it | 600 ms | |
| Append the new ones sorted, then `list.sort()` | 208 ms | |

In Python the fastest way to add 5,000 rows to a sorted million is to sort the million again. The merge is a million steps of bytecode, and that is slower than a whole sort in C. So 1.x did the reasonable thing: once a sorted view had more than 1,000 rows, new lines made it build the view again. At 50,000 lines a second that is the 111.6 seconds in the streaming table.

In Rust the merge is 35 times cheaper than the sort, so 2.0 has two paths for every buffer ([`src/buffer.rs`](https://github.com/mpryor/nothing-less/blob/main/src/buffer.rs)): `rebuild`, which makes it from nothing, and `update`, which filters only the new rows, makes keys only for them, and merges them in. Groups are updated in place. A test (`streaming_equals_rebuild`) holds `update` to exactly what `rebuild` gives.

This is a design gain more than a language one. The language is what made the cheap path cheap enough to be worth writing.

## 7. SIMD: a hit at a time, or a block at a time

SIMD instructions compare 16 or 32 bytes at once. There are two ways to find a byte with them, and on a table they give very different results.

The first is to look for the next hit. The [`memchr`](https://github.com/BurntSushi/memchr) crate does this: it passes over the text a block at a time until a block has a hit in it, says where, and is called again for the one after. It picks the widest instructions the processor has at run time.

The second is to take every block as it comes: compare its 32 bytes with the byte wanted, take one bit from each byte of the answer, and read off the bits that are set.

```rust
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

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
pub fn count_blocks(hay: &[u8], needle: u8) -> usize {
    use std::arch::x86_64::*;
    let want = _mm256_set1_epi8(needle as i8);
    let mut n = 0;
    let blocks = hay.chunks_exact(32);
    let rest = blocks.remainder();
    for (k, block) in blocks.enumerate() {
        // SAFETY: the block is 32 bytes
        let block = unsafe { _mm256_loadu_si256(block.as_ptr().cast()) };
        let mut bits = _mm256_movemask_epi8(_mm256_cmpeq_epi8(block, want)) as u32;
        while bits != 0 {
            std::hint::black_box(k * 32 + bits.trailing_zeros() as usize);
            n += 1;
            bits &= bits - 1; // clear the lowest bit that is set
        }
    }
    n + count_loop(rest, needle)
}
```

The `target_feature` line lets the compiler use AVX2 in that one function. Its caller checks first that the processor has it, with `is_x86_feature_detected!("avx2")`.

| Over the 83 MB file | Rust byte loop | Rust `memchr` | Rust, 32 bytes at a time | Python `bytes.count` |
|---|---:|---:|---:|---:|
| Find every line end (83 bytes apart) | 34.9 ms | 8.2 ms | 4.2 ms | 62 ms |
| Find every comma (10 bytes apart) | 33.6 ms | 35.8 ms | 9.0 ms | 65 ms |
| Find every `name0012` | 17.9 ms | 8.8 ms | | 42 ms |

Looking for the next hit pays when hits are rare, because the long runs between them are passed over at full width. Line ends are 83 bytes apart, and `memchr` finds them 4 times faster than the loop. Commas are ten bytes apart, so nearly every block has one, and each hit costs a return and a fresh start. There `memchr` is no faster than the loop.

A block at a time costs the same however close the hits are. It finds the commas nearly 4 times faster than either, and the line ends twice as fast as `memchr`.

Python is further behind here than in most of this page, but not far. `bytes.count` is C, and it is within 5 to 15 times of Rust.

**The split.** This is `ranges` from section 2 with the commas found that way. A block may run past the end of its line into the next, so the bits past the end are dropped:

```rust
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
pub fn ranges_blocks(text: &str, lines: &[&str]) -> Vec<Cell> {
    use std::arch::x86_64::*;
    let all = text.as_bytes();
    let want = _mm256_set1_epi8(b',' as i8);
    let mut cells = Vec::with_capacity(lines.len() * 8);
    for line in lines {
        let base = line.as_ptr() as usize - all.as_ptr() as usize;
        let end = base + line.len();
        let (mut start, mut i) = (base, base);
        while i < end && i + 32 <= all.len() {
            // SAFETY: the 32 bytes from `i` are inside the text
            let block = unsafe { _mm256_loadu_si256(all.as_ptr().add(i).cast()) };
            let mut bits = _mm256_movemask_epi8(_mm256_cmpeq_epi8(block, want)) as u32;
            if end - i < 32 {
                bits &= (1 << (end - i)) - 1;
            }
            while bits != 0 {
                let comma = i + bits.trailing_zeros() as usize;
                cells.push(Cell { start: start as u32, len: (comma - start) as u32 });
                start = comma + 1;
                bits &= bits - 1;
            }
            i += 32;
        }
        // the last bytes of the text, where a block of 32 does not fit
        for k in i.min(end)..end {
            if all[k] == b',' {
                cells.push(Cell { start: start as u32, len: (k - start) as u32 });
                start = k + 1;
            }
        }
        cells.push(Cell { start: start as u32, len: (end - start) as u32 });
    }
    cells
}
```

| Split 1,000,000 lines into ranges | 1 thread | 8 threads |
|---|---:|---:|
| Commas found by a byte loop | 48 ms | |
| Commas found by `memchr` | 43 ms | 13 ms |
| Commas found 32 bytes at a time | 17 ms | 12 ms |

On one thread it is 2.5 times faster. On eight the snippet was already down to 13 ms and gains little.

**In nless.** At first nless cut a plain CSV line with the standard library's `split`, into a list of cells for each line, and filled the table from that list. It now does what the snippet does, in [`src/scan.rs`](https://github.com/mpryor/nothing-less/blob/main/src/scan.rs), for every delimiter that is one byte and for runs of spaces: 32 bytes at a time with AVX2, 16 with SSE2 on any other x86-64 processor and with NEON on ARM64, which is every Apple silicon Mac. Which one is chosen at run time, from what the processor has. The same pass marks the quotes of a CSV line, and stops at a tab, which is shown widened and so is not a piece of its line. The cells are written straight into the table. A line with a tab in it, or with a quote anywhere but around a whole cell, is left to the general code as before. A delimiter of several bytes, such as `" | "`, is found with `memmem`.

That is two changes, and the speed test times them apart (`split_ways` in `src/perf_tests.rs`). Splitting a million lines, in ms:

| Delimiter | Before, 1 thread | Straight into the table, byte loop | And a block at a time | Before, 8 threads | Byte loop | A block at a time |
|---|---:|---:|---:|---:|---:|---:|
| Comma | 259 | 122 | 63 | 48 | 27 | 18 |
| Comma, every cell quoted | 254 | 156 | 105 | 48 | 32 | 24 |
| Tab | 262 | 121 | 62 | 48 | 27 | 18 |
| Runs of spaces | 280 | 133 | 89 | 55 | 29 | 22 |
| Space, bar, space | 256 | 105 | 105 | 48 | 24 | 24 |

The larger half of the gain is not SIMD. It is section 2 again: no list for each line, and no copy. SIMD then takes a third to a half off what is left on one thread, and a quarter to a third on eight. A delimiter of several bytes was found with `memmem` in both columns, so it gains only from the first change. These figures are from the AVX2 path. The SSE2 and NEON paths are held to the same answers by a test, and were not timed.

**The reader.** Cutting the input into lines was a byte loop over a copy of each read. It is now `memchr` over the bytes as they were read, with the lines appended to one block (section 2). Cutting a million lines out of reads of 1 MiB took 84 ms and takes 26 ms (`line_ends` in the speed test).

**The search.** The lines lie end to end in one text, so a search for plain text does not have to visit cells at all. One pass over the text finds the rows with a hit, and only those rows have their cells looked at, to say which cell it was:

```rust
pub fn matching_rows_text(text: &str, cells: &[Cell], re: &regex::Regex) -> Vec<u32> {
    let n = cells.len() / 8;
    let first = |row: usize| cells[row * 8].start as usize;
    let mut rows = vec![];
    let (mut row, mut at) = (0, first(0));
    while let Some(m) = re.find_at(text, at) {
        // the row the hit is in
        while row + 1 < n && first(row + 1) <= m.start() {
            row += 1;
        }
        if (0..8).any(|c| re.is_match(cell(text, cells, row, c))) {
            rows.push(row as u32);
        }
        row += 1;
        if row == n {
            break;
        }
        at = first(row);
    }
    rows
}
```

| Search 8,000,000 cells for `name0012` | Time |
|---|---:|
| Python, `re` on each cell, with `any()` | 930 ms |
| Python, `re` on each cell, in a plain loop | 612 ms |
| Python, `"name0012" in line` on whole lines | 95 ms |
| Rust, `regex` on each cell, 1 thread | 86 ms |
| Rust, `regex` on each cell, 8 threads | 27 ms |
| Rust, one pass over the text, 1 thread | 11 ms |

For cells of nine characters the search algorithm hardly matters in either language. What costs is the call for each cell: 8 million calls cost Python 612 ms and Rust 86 ms, and 1 million calls on whole lines cost Python 95 ms. One pass over the text makes a call for each hit, and the [`regex`](https://github.com/rust-lang/regex) crate finds a fixed string with SIMD inside. Only a pattern that is plain text can be searched this way. Any other is still tried on each cell.

**What it did to the table at the top.**

| | Before | Cells straight into the table, a block at a time | And lines kept as one block |
|---|---:|---:|---:|
| Every row loaded | 141 ms | 99 ms | 70 ms |
| Search for `name0012` | 106 ms | | 17 ms |
**A regex with groups, and JSON.** Neither of these gains from finding bytes faster. A line cut by a regex took 1.7 µs, six times a comma line, and five sixths of that was inside the regex engine. A line of JSON took the same, most of it in the JSON parser and the rest in writing the values out again. Both were made faster the same way: by code that does only what this one job needs, with the general code kept for every line it is not sure of.

The `regex` crate can say quickly whether a line matches. To say where each group began and ended it falls back on slower engines that carry the group positions along with every step. A log format, though, is nearly always a simple pattern: `(\S+) (\d+),(.*?),(.*)` is a run of one kind of byte, then a literal, then another run. So when a pattern is given, nless now tries to turn it into a short list of steps of that kind ([`src/pattern.rs`](https://github.com/mpryor/nothing-less/blob/main/src/pattern.rs)), and runs the steps on each line:

- A run that cannot be followed by one of its own bytes never has to give any back. `\S+` before a space is like that, and so is `\d+` before a comma. It is one loop.
- A run that can, such as `.*?` before a comma, can only end where the next literal starts. `memchr` finds that place, where a regex engine would try every byte on the way.
- Everything else backtracks as a textbook matcher does, with a limit on the work for each line.

The pattern is read through `fancy-regex`'s own parser, so that it means here what it means there. Look-arounds, backreferences, possessive groups, Unicode classes and lines that are not ASCII are left to the engine, and so is a line on which the steps reach their limit.

JSON was read by `serde_json` into a tree: a map, with a `String` for each key and each value, built and thrown away for each line. Each value was then written out again as a cell. [`src/jsonrow.rs`](https://github.com/mpryor/nothing-less/blob/main/src/jsonrow.rs) walks the line once and builds nothing:

- A string with no escape in it is a range of the line, as in section 2. So is a number that Python would write the same way.
- Log lines have the same keys in the same order. What stands between two values, such as `,"status":"`, is on this line what it was on the last one, so it is compared with the last line's in one step, and not read again as a comma, a key and a colon.
- The end of a string is looked for 8 bytes at a time, in a `u64`, with ordinary arithmetic.
- A list or an object inside is written out once, in the form `json.dumps` gives it, straight from the text.

A key with an escape in it, a key that comes twice, `\u` in a string, `NaN`, and anything that is not JSON are left to the parser, which has the last word on what is valid.

Splitting a million lines, in ms (`split_ways` again):

| Lines | Before, 1 thread | Now | Before, 8 threads | Now |
|---|---:|---:|---:|---:|
| A regex of eight groups on comma lines | 1,690 | 188 | 309 | 37 |
| The Spring Boot log format | 2,098 | 244 | 347 | 42 |
| A pattern with `.*?` in it | 3,752 | 142 | 598 | 26 |
| JSON, eight plain values | 1,673 | 171 | 303 | 38 |
| JSON with a list and an escaped string | 2,312 | 395 | 429 | 91 |

In the app, a file of a million JSON lines was loaded in 438 ms and is now loaded in 151 ms. A Spring Boot log of a million lines went from 425 ms to 95 ms (`a_million_lines_of_json_and_of_a_log`). `--no-tui` still splits the general way and gains nothing here.

There is no SIMD of nless's own in either file, and no `unsafe`. Both are the opposite of the usual advice to use the library. The libraries are right, and are still what decides every doubtful line. They are also general, and a pager reads a million lines that all look alike. Each file is held to the library by a test on random input: 400 random patterns and every built-in log format against `fancy-regex`, and 60,000 random lines against `serde_json`, with the same cells required from both.

The sorts, the filter and the group did not move. None of their time goes to finding bytes.

What nless 2.0 uses, then:

- `memchr` to cut the input into lines, and in the reader of quoted CSV fields.
- `src/scan.rs` to cut a line into cells, a block at a time.
- `memmem` for a delimiter of several bytes.
- The `regex` crate, through `fancy-regex`, for search and filters. A search for plain text runs it once over the whole text.
- `src/pattern.rs` to cut a line by a log format or another regex with groups, with `fancy-regex` behind it for the patterns and lines it does not take.
- `src/jsonrow.rs` to read a line of JSON, with `serde_json` behind it.

## 8. Nothing to start

| | Python 1.18.0 | Rust 2.0 |
|---|---:|---:|
| `python -c pass` | 9.7 ms | |
| `import textual.app` | 169 ms | |
| `nless --version` | 271 ms | 1.4 ms |
| `nless --no-tui` on a file of 2,000 rows | 286 ms | 7.0 ms |

Before the Python version reads a byte it imports about 600 modules. A pager is run at the end of a pipe many times a day, mostly on small inputs, and there this fixed cost is the whole of the wait.

## What made little difference

- **`memchr` for the commas.** The crate that finds line ends 4 times faster than a loop does nothing for hits ten bytes apart (section 7). nless stopped there at first, and the first draft of this page concluded from it that SIMD does not help a table. It does. That was the wrong way to use it.
- **A faster hash function.** Rust's standard hash map uses a hash that is slow on purpose, to resist crafted keys, and nless uses `ahash` in its place. Grouping a million rows by a column of 200 values takes 25 ms with the standard one and 18 ms with `ahash`. With a million different values it takes 143 ms and 119 ms. Python's `Counter` takes 103 ms and 288 ms, so its dictionaries are within 2 to 6 times of Rust.
- **Drawing.** Both versions draw only the rows on screen.

## What it cost

The Rust version is 40,700 lines, of which 10,200 are tests. The Python version was 24,700 lines, with 20,400 lines of tests beside it. Rust took more code for the same features, partly because the pieces of Python that 1.x defined its cells by (`str.strip`, `csv.reader`, `json.dumps`, how a float prints) had to be matched by hand in `src/pyfmt.rs`.

A rewrite that is faster and subtly different would be worse than no rewrite. Three things guard against that: screens and batch output recorded from the Python version and compared with the Rust output (`tests/golden/`), views checked against the same query in SQLite (`src/reconcile.rs`), and the test that holds `update` to `rebuild`. Each fast path of section 7 is held to the general code in the same way.

There is `unsafe` code in two places. One is two calls into libc (`getuid` and `kill`) for the control socket, and one line in a test. The other is `src/scan.rs`, which reads 16 or 32 bytes at a time through a pointer, where the compiler cannot check that the bytes are there. Each of those reads comes after a test that the whole block is inside the text, and a test runs every wide routine against the plain byte loop on 16,000 pieces of text of up to 200 bytes, with five things to look for in each, and requires the same answer. That file is worth up to half of the split on one thread and a third of it on eight. The rest of the speed above comes from code the compiler checks.

## Run it yourself

```bash
cd scripts/rewrite-bench
python gen.py 1000000 > big.csv

# the snippets
python snip.py big.csv
cargo run --release --bin mi -- big.csv       # with mimalloc
cargo run --release --bin sys -- big.csv      # with the system allocator
cargo run --release --bin mi -- big.csv ranges   # one part by itself: objects, ranges, par, lines, bytes, sort, merge, search, widths, group

# nless 2.0, from the top of the repository
cargo test --release --bin nless perf_tests -- --ignored --nocapture --test-threads=1

# nless 1.18.0, in an environment with textual installed
mkdir /tmp/nless-1.x && git archive python-1.x | tar -x -C /tmp/nless-1.x
PYTHONPATH=/tmp/nless-1.x python py_app.py big.csv
PYTHONPATH=/tmp/nless-1.x python py_stream.py big.csv sort
```

Add `1000000 sample` to the `py_app.py` line to see where each step of the Python app spends its time. `RAYON_NUM_THREADS=1` in front of a Rust command holds it to one thread. The memory figures are from runs of one part by itself, since a part run after another is given memory the earlier one freed. The speed test of nless also prints the two tables of section 7 that are about nless itself (`split_ways` and `line_ends`).
