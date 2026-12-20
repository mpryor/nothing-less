# What made the Rust rewrite fast

nless 1.x was written in Python, on top of [Textual](https://textual.textualize.io/). nless 2.0 is the same program rewritten in Rust, with the same features and the same keys. On a CSV file with a million rows, this is the difference:

| On 1,000,000 rows (83 MB) | Python 1.18 | Rust 2.0 | Speedup |
|---|---:|---:|---:|
| First rows on screen | 677 ms | 19 ms | 36× |
| Every row loaded | 4,647 ms | 70 ms | 66× |
| Sort by a text column | 7,375 ms | 548 ms | 13× |
| Sort by a number column | 5,795 ms | 112 ms | 52× |
| Search every cell for `name0012` | 10,464 ms | 17 ms | 620× |
| Filter a column by `^err` | 5,813 ms | 267 ms | 22× |
| Group the 250,000 filtered rows by a column | 3,072 ms | 24 ms | 128× |
| `nless --version` | 271 ms | 1.4 ms | 190× |

"Rust is faster than Python" doesn't explain a table like that. The speedups run from 13× to 620×, and Python's own building blocks (`str.split`, `sorted`, `re`) are written in C and are not slow.

So this post takes the gain apart, one technique at a time. Each technique gets a few lines of Python and a few lines of Rust that do the same job, timed on the same machine, so you can see what it is worth by itself. All of the code is in [`scripts/rewrite-bench`](https://github.com/mpryor/nothing-less/tree/main/scripts/rewrite-bench), and the [last section](#run-it-yourself) shows how to run it.

## The short version

| | What changed | What it bought |
|---|---|---|
| [1](#1-compiled-loops) | Loops over rows and cells are compiled | 30–60× on any loop that touches every cell |
| [2](#2-cells-as-positions-not-strings) | A cell is stored as a position in the text, not as a string | The split is 20× faster and holds a tenth of the memory |
| [3](#3-memory-without-a-garbage-collector) | No garbage collector, and a faster allocator | The collector was 63% of Python's split. The allocator nearly halves a text sort |
| [4](#4-all-the-cores) | Every core is used | 1.3× to 5×, depending on the action |
| [5](#5-sort-keys-without-objects) | Sort keys are plain numbers | Keys are made 5× faster. The sort itself only gains from threads |
| [6](#6-merging-new-rows-instead-of-re-sorting) | New rows are merged into a sorted view | Adding 5,000 rows to a sorted million takes 5 ms, not 170 ms |
| [7](#7-simd-a-block-at-a-time) | Delimiters are found 32 bytes at a time | Commas are found 4× faster. With the layout changes around it, the load time halved |
| [8](#8-parsers-for-the-lines-you-actually-get) | Regex and JSON lines get their own parsers | Those lines are split about 9× faster |
| [9](#9-no-interpreter-to-start) | There is no interpreter to start | 271 ms of startup becomes 1.4 ms |

Sections 1 to 4 are what the language gives you. Sections 5 and 6 are about sorting and streams, where the design mattered as much as the language. Sections 7 and 8 are optimisation done on top. Before any of that, it helps to see where the Python version was losing its time.

## Where the Python version spent its time

1.x was not a careless program. It kept parsed rows and column widths between actions, sorted row numbers instead of rows, and batched streaming updates. Two problems were left.

### Python overhead between the fast parts

This is a profile of 1.x reading the file and writing it back out with `--no-tui`. The profiler more than doubles the run time, so look at the proportions, not the seconds.

| Where | Calls | Time in the function itself |
|---|---:|---:|
| The loop over the lines | 1 | 3.9 s |
| `split_line`, which splits one line | 1,000,001 | 3.8 s |
| A check of each cell, with `any()` and a generator | 1,000,001 | 3.5 s |
| `csv.writer.writerow` | 1,000,001 | 1.6 s |
| `str.strip` | 10,000,000 | 1.3 s |
| `str.replace` | 8,000,000 | 1.2 s |
| `len` | 10,000,000 | 0.8 s |
| **`str.split`** | **1,000,000** | **0.6 s** |

`str.split` does the real work, and it is the last row: 3% of the profile. Everything above it is Python code calling small C functions tens of millions of times. Each call is quick. The time goes to the interpreter getting from one call to the next.

### Every action redid everything

The second problem was a design decision. In 1.x, every action ran the whole pipeline again: filter, time window, groups, column types, sort, put the cells in display order, mark the search matches, measure the columns.

Sampling the app's stack during a search shows what that cost:

| During a search | Share of the time |
|---|---:|
| Marking the matches | 40% |
| Making the sort keys again | 33% |
| Putting cells in display order | 19% |
| Sorting again | 8% |

Sixty percent of a search went to sorting rows that the search had not changed. Sorting had the same problem: a sort by a number column spent 15% of its time sorting, and the rest making keys and reordering cells.

This part is not Python's fault. A Python version that kept the sorted order between actions would have been much faster. That is why the snippets below don't compare Rust with what 1.x did. They compare it with the fastest way Python has of doing each job.

A note on the snippets: the Python ones start from `lines`, a list of the million lines. The Rust ones start from `text`, the whole file as one `&str`, and `lines`, a `Vec<&str>` of slices of it.

## 1. Compiled loops

Take the simplest loop a pager needs: find the widest cell in each column, so the table can be laid out.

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
| Python, `max(map(len, column))` for each column | 239 ms |
| Rust, the same loop over `Vec<Vec<String>>`, system allocator | 18.1 ms |
| Rust, the same loop over `Vec<Vec<String>>`, mimalloc | 9.0 ms |
| Rust, over `Cell`s as above | 3.8 ms |

Python spends about 64 ns on each cell. For every one it fetches the object, calls `len`, allocates an integer for the answer, compares, and updates reference counts. Moving the loop into C with `max(map(len, …))` halves that, but the table has to be turned into columns first, and that takes another 480 ms.

The Rust loop compiles to a few instructions per cell. Given the same data layout as Python, a list of lists of strings, it is 30 to 60 times faster. That is the gain from compiling.

The last row is a second, separate gain of 2 to 5 times. The loop is the same, but it reads `Cell`s that lie next to each other in one block of memory, where the rows above it follow a pointer to a string somewhere else for every cell. (This is also why the allocator shows up in a loop that allocates nothing. The two `Vec<Vec<String>>` rows differ only in where each allocator happened to put the strings.)

That layout is the next section.

## 2. Cells as positions, not strings

This is the change that mattered most.

The obvious way to hold a table is a list of rows, each a list of strings. It is what `split` gives you:

```python
def split_rows(lines):
    return [line.split(",") for line in lines]
```

Here is the same thing in Rust, with the same layout:

```rust
pub fn objects(lines: &[&str]) -> Vec<Vec<String>> {
    lines.iter().map(|l| l.split(',').map(str::to_string).collect()).collect()
}
```

And here is what nless 2.0 does. It keeps the text of the file once, and for each cell it records where the cell starts and how long it is:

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
| Rust, `Vec<Vec<String>>`, system allocator | 371 ms | 465 MB | 158 ms |
| Rust, `Vec<Vec<String>>`, mimalloc | 204 ms | 294 MB | 47 ms |
| Rust, positions | 45 ms | 62 MB | 0.1 ms |

Two things to notice.

**Rust with Python's layout is not much faster than Python.** `str.split` is C. With the garbage collector out of the way (section 3), Python takes 340 ms and Rust takes 371 ms. Nine million small allocations cost about the same in any language.

**The layout is where the gain is.** A Python `str` has a 40-byte header in front of its characters. The cells in this file average 9 characters, so the table works out at 75 bytes per cell, and an 83 MB file becomes 597 MB of objects. A position is 8 bytes, and all eight million of them sit in one block of memory that is allocated once and freed once.

### Why Python can't do the same

You can't take this idea back to Python. A slice of a `str` is always a new object, so reading a cell through a position would create the very object the position was meant to avoid. Even finding the commas one at a time from Python code takes 705 ms, twice as long as letting `split` do it. In Python the fastest design is the one that stays inside C the longest.

In Rust, `&text[a..b]` is a pointer and a length. Nothing is copied, and the compiler checks that the slice is not used after the text is gone.

### What nless stores

In [`src/store.rs`](https://github.com/mpryor/nothing-less/blob/main/src/store.rs):

- The lines of an input are kept once, in one `String` that only grows.
- A cell is `CellRef { start: u32, len: u32 }`, counted from the start of its line.
- A few cells are not a plain piece of their line, such as a quoted CSV field with `""` in it, or a value taken out of JSON. Those go in a side list, and the top bit of `start` marks them.
- What a buffer shows is a `Vec<u32>` of row numbers. A filter that keeps 250,000 rows of a million allocates 1 MB. A sort moves row numbers. Neither copies a cell.

### The same idea for lines

Lines get the same treatment. The usual way to read a file gives you a `Vec<String>`, which is one allocation and one UTF-8 check per line. nless keeps the lines end to end in one `String`, with a list of where each one starts, and checks the bytes as UTF-8 once.

| 83 MB of bytes into 1,000,000 lines | Time | Memory held |
|---|---:|---:|
| Python, `data.decode().split("\n")` | 84 ms | 131 MB |
| Rust, `Vec<String>`, system allocator | 51 ms | 116 MB |
| Rust, `Vec<String>`, mimalloc | 38 ms | 116 MB |
| Rust, one `String` and the line starts | 17 ms | 90 MB |

The reader thread hands text to the UI thread in this form ([`Block` in `src/input.rs`](https://github.com/mpryor/nothing-less/blob/main/src/input.rs)), so a line is never an allocation of its own.

## 3. Memory without a garbage collector

### The collector

The second row of the table in section 2 was the same Python code with the collector turned off:

```python
import gc

gc.disable()
rows = [line.split(",") for line in lines]     # 340 ms, was 923 ms
gc.enable()
```

CPython frees most objects by counting references to them. To catch objects that refer to each other in a circle, it also runs a collector, which starts every time 2,000 more container objects have been created than freed. Building a million lists starts it hundreds of times, and each time it walks lists that are all still in use.

That was 63% of the split. Python lets you turn the collector off around a bulk load, and 1.x never did.

### Reference counts

Every time Python code touches a cell, it adds one to a counter in the object's header, and later subtracts it again. So even reading a table writes to memory all over the heap. In Rust, ownership is settled when the program is compiled, and reading a cell writes nothing.

Freeing is the same story. Dropping the Python table takes 106 ms, because nine million objects are freed one at a time. Dropping eight million positions is a single call.

### The allocator

Not everything in nless is a position. A sort by a text column makes a small list for each row (the name cut into text and number parts, so that `name2` sorts before `name10`), and it does this on every core at once. That is the kind of work where the allocator matters, and swapping it for [mimalloc](https://github.com/microsoft/mimalloc) is two lines:

```rust
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
```

| nless 2.0 on 1,000,000 rows | System allocator | mimalloc |
|---|---:|---:|
| Sort by a text column | 996 ms | 548 ms |
| Sort by a number column | 181 ms | 112 ms |
| Every row loaded | 75 ms | 70 ms |
| Search | 17 ms | 17 ms |

It nearly halves the action that allocates the most, and does nothing for the search, which allocates almost nothing.

## 4. All the cores

Here is the split from section 2 again, in parallel. In Python:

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
| Rust, 1 thread | 45 ms |
| Rust, 8 threads | 13 ms |

In Python, both ways of going parallel made it slower. Threads take turns: only the one holding the interpreter's lock runs Python code. Processes do run at the same time, but each one sends its lists back to the parent as bytes, and the parent builds every object again. (Python 3.13 has an experimental build without the lock. It was not measured here.)

In Rust, each thread fills a list of its own from text that all of them only read. The compiler checks this. If the closure tried to change something the threads share, the program would not compile.

Eight cores do not give 8×, though. This is the whole app, on one thread and on eight:

| Action | Python 1.18 | Rust, 1 thread | Rust, 8 threads |
|---|---:|---:|---:|
| Load | 4,647 ms | 113 ms | 70 ms |
| Sort by text | 7,375 ms | 1,567 ms | 548 ms |
| Sort by number | 5,795 ms | 421 ms | 112 ms |
| Search | 10,464 ms | 85 ms | 17 ms |
| Filter | 5,813 ms | 347 ms | 267 ms |
| Group | 3,072 ms | 61 ms | 24 ms |

The cores give between 1.3× (the filter) and 5× (the search). The middle column is the more telling one: on a single core, the Rust version is already 5 to 120 times faster than the Python one. Threads help, but most of the gain was there without them.

## 5. Sort keys without objects

Sorting is the one place where the two versions work the same way. Both make one key for each row, then sort a list of row numbers by those keys. The rows themselves never move.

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

On one thread, Rust's sort is barely faster than Python's. `sorted` is C, and it has a fast path for a list of floats. The gains are elsewhere: making the keys without an object for each one is 5× faster, and using every core makes the sort 6× faster. In Rust that last step means writing `par_sort_by` where you had `sort_by`.

If this snippet takes 310 ms in Python, why did the same sort take 5.8 s in the 1.x app? Because of the pipeline described earlier: a general key function called once per cell, and every row put back into display order afterwards.

## 6. Merging new rows instead of re-sorting

Now suppose a view of 995,000 rows is already sorted, and 5,000 more rows arrive. There is no need to sort a million rows again. Sort the 5,000, then merge them in:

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
| Append the new ones, then `list.sort()` | 208 ms | |

In Python, the fastest way to add 5,000 rows to a sorted million is to sort the million again. The merge is a million steps of bytecode, and that loses to a full sort in C. So 1.x did the sensible thing for Python: once a sorted view had more than 1,000 rows, new lines made it build the view again from scratch.

In Rust, the merge is 35 times cheaper than the sort. So every buffer in 2.0 has two paths ([`src/buffer.rs`](https://github.com/mpryor/nothing-less/blob/main/src/buffer.rs)):

- `rebuild` makes the view from nothing.
- `update` filters only the new rows, makes keys only for them, and merges them in. Groups are updated in place.

A test, `streaming_equals_rebuild`, checks that `update` always ends up with exactly what `rebuild` would give.

Here is what that does to a live stream. Each version was given 300,000 rows, then 200,000 more over four seconds, which is 50,000 lines a second:

| | What happened |
|---|---|
| Python 1.18, plain view | All 200,000 lines were shown 7.1 s after the first was sent |
| Python 1.18, view sorted by amount | All shown after 111.6 s |
| Rust 2.0, with a sorted, a filtered and a grouped view open | Kept up, using 0.20 s of work for each second of input. The slowest batch of 5,000 lines took 82 ms |

This is a gain from design more than from the language. But it was the language that made the cheap path cheap enough to be worth writing.

## 7. SIMD, a block at a time

SIMD instructions compare 16 or 32 bytes in one step. The first attempt to use them in nless gained nothing, and the second halved the load time. The difference was in how the question was asked.

### Two ways to find a byte

**Ask for the next hit.** This is what the [`memchr`](https://github.com/BurntSushi/memchr) crate does. It moves through the text a block at a time until it reaches a block with the byte in it, tells you where the byte is, and you call it again for the next one.

**Take every block.** Load 32 bytes, compare all of them with the byte you want, and get back a 32-bit number with one bit set for each match. Then read the positions off the bits:

```rust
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

Reading it from the inside out: `_mm256_cmpeq_epi8` compares the 32 bytes with the wanted byte, `_mm256_movemask_epi8` turns the result into one bit per byte, and `trailing_zeros` gives the position of the lowest set bit. `count_loop` is a plain byte loop for the last few bytes. The `black_box` stands in for whatever a real reader would do with the position.

The `target_feature` line lets the compiler use AVX2 inside this one function. The caller checks that the processor has it first, with `is_x86_feature_detected!("avx2")`.

| Over the 83 MB file | Byte loop | `memchr` | 32 bytes at a time |
|---|---:|---:|---:|
| Find every line end (one every 83 bytes) | 34.9 ms | 8.2 ms | 4.2 ms |
| Find every comma (one every 10 bytes) | 33.6 ms | 35.8 ms | 9.0 ms |

The first row is why `memchr` has the reputation it has. When hits are far apart it passes over the gaps at full speed, and it is 4× faster than the loop.

The second row is why the first attempt failed. Commas in a CSV are ten bytes apart, so nearly every block of 32 has one in it. `memchr` stops, returns, and starts again, over and over, and ends up no faster than the loop. The first version of nless 2.0 stopped there, and the first draft of this post concluded that SIMD does not help with tables.

Taking every block costs the same however close together the hits are. It finds the commas nearly 4× faster than either of the others.

(Python is closer here than you might expect. `bytes.count` is C, and it does both jobs in about 65 ms.)

### What it did for the load

nless now splits lines this way, in [`src/scan.rs`](https://github.com/mpryor/nothing-less/blob/main/src/scan.rs). A few details:

- It works for any delimiter that is a single byte, and for runs of spaces.
- It uses AVX2 (32 bytes) where the processor has it, SSE2 (16 bytes) on any other x86-64 machine, and NEON on ARM64, which covers every Apple silicon Mac. The choice is made at run time.
- The same pass notes where the quotes are in a CSV line.
- Unusual lines, such as one with a tab in it or a quote in the middle of a cell, are left to the general splitter.
- A delimiter of several bytes, such as `" | "`, is found with `memmem`.

SIMD was not the only change made at that point, and it was not the larger one. The old code split each line into a temporary list of cells and then copied that list into the table. Writing cells straight into the table, which is section 2 again, gained more than the SIMD did:

| Split 1,000,000 lines, 1 thread | A temporary list per line | Straight into the table | And 32 bytes at a time |
|---|---:|---:|---:|
| Comma | 259 ms | 122 ms | 63 ms |
| Comma, every cell quoted | 254 ms | 156 ms | 105 ms |
| Tab | 262 ms | 121 ms | 62 ms |
| Runs of spaces | 280 ms | 133 ms | 89 ms |

On eight threads, the comma row reads 48 ms, 27 ms and 18 ms.

Together with handing lines over in blocks (the end of section 2), this took the load of the million-row file from 141 ms to 70 ms.

Line ends are the opposite case from commas. They are far apart, so the reader uses `memchr` to find them, on the bytes as they were read and without copying them first. Cutting a million lines out of the input went from 84 ms to 26 ms.

### Searching the text, not the cells

Keeping all the lines in one block of text pays off a second time. A search for plain text does not need to visit cells at all. It can run once over the whole text, and for each hit, work out which row the hit is in. Only those rows have their cells checked, to see which cell it was.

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
| Python, `re` on each cell | 612 ms |
| Python, `"name0012" in line` on whole lines | 95 ms |
| Rust, `regex` on each cell, 1 thread | 86 ms |
| Rust, `regex` on each cell, 8 threads | 27 ms |
| Rust, one pass over the text, 1 thread | 11 ms |

With cells of nine characters, the search algorithm hardly matters. What costs is making a call for each cell: 8 million calls cost Python 612 ms and Rust 86 ms. One pass over the text makes a call for each hit instead, and the [`regex`](https://github.com/rust-lang/regex) crate uses SIMD of its own to find a fixed string.

In the app, the search for `name0012` went from 106 ms to 17 ms. This only works when the pattern is plain text. A real regex is still tried on each cell.

## 8. Parsers for the lines you actually get

Two kinds of input gained nothing from finding bytes faster: lines cut up by a regex with groups, and lines of JSON. Each took about 1.7 µs per line, six times as long as a CSV line, and most of that time was inside a library. For one it was the regex engine, for the other the JSON parser.

Both libraries are correct, and both are general. A log file is a million lines that all look alike. So each kind of line got a fast path that handles the common shape, and passes anything it is not sure about back to the library.

### Regex with groups

The `regex` crate can say very quickly whether a line matches. Saying where each group starts and ends is much slower, because it has to switch to an engine that carries the group positions along at every step.

But a log format is nearly always a simple pattern. `(\S+) (\d+),(.*?),(.*)` is a run of one kind of character, then a literal, then another run. So when you give nless a pattern, it tries to turn the pattern into a short list of steps like that ([`src/pattern.rs`](https://github.com/mpryor/nothing-less/blob/main/src/pattern.rs)), and runs the steps on each line:

- A run that cannot be followed by one of its own characters never has to give any back. `\S+` before a space is like that, and so is `\d+` before a comma. It becomes a single loop.
- A run that can, such as `.*?` before a comma, can only end where the next literal starts. `memchr` finds that place directly, where a regex engine would try every byte on the way.
- Anything else backtracks the way a textbook matcher does, with a limit on the work per line.

The pattern is read with `fancy-regex`'s own parser, so it means the same thing in both places. Look-arounds, backreferences, possessive groups, Unicode classes, lines that are not ASCII, and lines that hit the work limit all go to the regex engine as before.

### JSON

`serde_json` read each line into a tree: a map with a `String` for every key and every value, built and thrown away for each line. Each value was then written out again as a cell. [`src/jsonrow.rs`](https://github.com/mpryor/nothing-less/blob/main/src/jsonrow.rs) walks the line once and builds nothing:

- A string with no escapes in it is a position in the line, as in section 2. So is a number that Python would print the same way.
- Log lines have the same keys in the same order. The text between two values, such as `,"status":"`, is the same on this line as on the last one, so it is compared with the last line's in one step and not parsed again.
- The end of a string is looked for 8 bytes at a time, with ordinary arithmetic on a `u64`.
- A nested list or object is written out once, in the form `json.dumps` would give it.

A key with an escape in it, a repeated key, `\u` in a string, `NaN`, and anything that is not valid JSON are left to `serde_json`, which has the last word on what is valid.

### What they gained

| Split 1,000,000 lines, 1 thread | Library on every line | With the fast path |
|---|---:|---:|
| A regex of eight groups | 1,690 ms | 188 ms |
| The Spring Boot log format | 2,098 ms | 244 ms |
| A pattern with `.*?` in it | 3,752 ms | 142 ms |
| JSON, eight plain values | 1,673 ms | 171 ms |
| JSON with a list and an escaped string | 2,312 ms | 395 ms |

The ratios are about the same on eight threads. In the app, a file of a million JSON lines loads in 151 ms where it took 438 ms, and a Spring Boot log of a million lines loads in 95 ms where it took 425 ms. (`--no-tui` does not use these fast paths yet.)

How do you trust a hand-written parser? Each one is tested against its library on random input: 400 random patterns and every built-in log format against `fancy-regex`, and 60,000 random lines against `serde_json`. Both sides have to produce the same cells. Neither file has any `unsafe` in it.

## 9. No interpreter to start

| | Python 1.18 | Rust 2.0 |
|---|---:|---:|
| `python -c pass` | 9.7 ms | |
| `import textual.app` | 169 ms | |
| `nless --version` | 271 ms | 1.4 ms |
| `nless --no-tui` on a file of 2,000 rows | 286 ms | 7.0 ms |

Before the Python version reads a byte, it imports about 600 modules. A pager is run at the end of a pipe many times a day, mostly on small inputs, and there this fixed cost is the entire wait.

## What made little difference

- **A faster hash function.** Rust's standard hash map uses a hash that is slow on purpose, to resist crafted keys. nless uses `ahash` in its place. Grouping a million rows by a column of 200 values takes 25 ms with the standard hash and 18 ms with `ahash`. Python's dictionaries are not far behind either: `Counter` does the same job in 103 ms.
- **Drawing.** Both versions draw only the rows that are on screen.

## What it cost

**More code.** The Rust version is 40,700 lines, of which 10,200 are tests. The Python version was 24,700 lines, with 20,400 lines of tests beside it. Some of the extra code is there only to match Python. 1.x defined what a cell looks like in terms of `str.strip`, `csv.reader`, `json.dumps` and the way Python prints a float, and all of that had to be reproduced by hand in `src/pyfmt.rs`.

**A lot of checking.** A rewrite that is faster and subtly different would be worse than no rewrite. Three sets of tests guard against that:

- Screens and batch output recorded from the Python version are compared with the Rust output (`tests/golden/`).
- Views are checked against the same query run in SQLite (`src/reconcile.rs`).
- `streaming_equals_rebuild` holds the streaming path to the rebuild path.

Each fast path in sections 7 and 8 is tested against the general code it stands in for.

**A little `unsafe`.** It is in two places. One is a pair of calls into libc (`getuid` and `kill`) for the control socket, and one line in a test. The other is `src/scan.rs`, the SIMD code, which reads 16 or 32 bytes at a time through a raw pointer. Each of those reads comes after a check that the whole block is inside the text. A test runs every SIMD routine against the plain byte loop on 16,000 short inputs and requires the same answer. Everything else in this post comes from code the compiler checks.

## How it was measured

Everything ran on one machine: an Intel i7-9700K (8 cores), 15 GB of memory, Linux under WSL2, Python 3.13.6, and the release build of nless 2.0.

- **The file** has a million rows of eight columns: a row number, a name, a department, a city, an amount, a date, a status and a note. `scripts/rewrite-bench/gen.py` writes it.
- **The app timings** were taken inside the app, with no terminal attached. The Rust figures come from its own speed test (`src/perf_tests.rs`), which sends key presses to the app. The Python figures come from `py_app.py`, which runs the same steps through Textual's test pilot and waits for each result to appear.
- **Each app figure** is the best of two runs for Python, and of three or more for Rust. They barely moved between runs, with two exceptions on the Rust side: the first rows appeared after anything from 13 to 23 ms (19 is typical), and one load in eight took 160 ms where the others took 70 to 79.
- **The snippet timings** are the best of three to nine runs. The memory figures come from running one part by itself, because a part that runs after another is given memory the earlier one freed.
- **Drawing** is not in any of these numbers. Neither version draws rows that are off screen.

The gap is there without the interface, too. This is `--no-tui`, which reads the file and writes the result to another file:

| `nless --no-tui` on the same file | Python 1.18 | Rust 2.0 |
|---|---:|---:|
| Every row | 7.6 s | 0.56 s |
| Sorted by amount | 11.0 s | 1.24 s |
| Rows with status `error` | 5.90 s | 0.42 s |
| Grouped by department | 4.76 s | 0.36 s |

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

A few options:

- Add `1000000 sample` to the `py_app.py` line to see where each step of the Python app spends its time.
- Put `RAYON_NUM_THREADS=1` in front of a Rust command to hold it to one thread.
- The speed test of nless also prints the split and line-reading figures from sections 7 and 8 (`split_ways` and `line_ends`).
