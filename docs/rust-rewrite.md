# What made the Rust rewrite fast

nless 1.x was written in Python, on top of [Textual](https://textual.textualize.io/). nless 2.0 is the same program rewritten in Rust, with the same features and the same keys. On a CSV file with a million rows, this is the difference:

| On 1,000,000 rows (83 MB) | Python 1.18 | Rust 2.0.2 | Speedup |
|---|---:|---:|---:|
| First rows on screen | 677 ms | 19 ms | 36× |
| Every row loaded | 4,647 ms | 49 ms | 95× |
| Sort by a text column | 7,375 ms | 46 ms | 160× |
| Sort by a number column | 5,795 ms | 28 ms | 210× |
| Search every cell for `name0012` | 10,464 ms | 12 ms | 870× |
| Filter a column by `^err` | 5,813 ms | 21 ms | 280× |
| Group the 250,000 filtered rows by a column | 3,072 ms | 2.3 ms | 1,300× |
| `nless --version` | 271 ms | 1.4 ms | 190× |

The Rust column is version 2.0.2. The first Rust release, 2.0.0, was already most of the way there: it loaded the file in 70 ms and sorted it by a text column in 548 ms. [What changed after 2.0.0](#what-changed-after-200) covers the rest.

"Rust is faster than Python" doesn't explain a table like that. The speedups run from 36× to 1,300×, and Python's own building blocks (`str.split`, `sorted`, `re`) are written in C and are not slow.

This post takes the gain apart. Three changes account for most of it, and they get most of the space. Each one comes with a few lines of Python and a few lines of Rust that do the same job, timed on the same machine, so you can see what it is worth by itself. All of the code is in [`scripts/rewrite-bench`](https://github.com/mpryor/nothing-less/tree/main/scripts/rewrite-bench), and the [last section](#run-it-yourself) shows how to run it.

## Key takeaways

<div class="nl-cards">
<div class="nl-card">
<p class="nl-num">30–60×</p>
<p class="nl-unit">on any loop that touches every cell</p>
<p class="nl-what"><a href="#1-compiled-loops">1. Loops are compiled</a></p>
<p class="nl-why">Python's C functions were not slow. Getting from one to the next was: <code>str.split</code> did the real work of a load and took 3% of the time.</p>
</div>
<div class="nl-card">
<p class="nl-num">20×</p>
<p class="nl-unit">faster to split a file, in a tenth of the memory</p>
<p class="nl-what"><a href="#2-cells-as-positions-not-strings">2. A cell is a position, not a string</a></p>
<p class="nl-why">The text of the file is kept once. A cell is 8 bytes that say where it starts and how long it is, so nothing is allocated for it.</p>
</div>
<div class="nl-card">
<p class="nl-num">35×</p>
<p class="nl-unit">cheaper to add rows to a sorted view than to sort it again</p>
<p class="nl-what"><a href="#3-only-the-work-that-changed">3. Only the work that changed is done</a></p>
<p class="nl-why">1.x ran its whole pipeline on every action, and 60% of a search was sorting rows that had not moved. 2.0 keeps each view and adds to it.</p>
</div>
</div>

Three things mattered less than expected:

- **Python's C code was not the slow part.** `str.split`, `sorted` and `re` hold their own. Rust splitting the file into a string per cell, the way Python does, takes 371 ms. Python takes 340 ms once its garbage collector is out of the way.
- **Threads were not the main gain.** On a single core the Rust version is already 40 to 390 times faster than 1.x. Eight cores add another 2× to 5×.
- **SIMD only paid the second time.** Asking for one comma at a time gained nothing. Reading 32 bytes at a time found commas 4× faster, and even then a layout change made alongside it gained more.

Everything else (the garbage collector, the allocator, the cores, sort keys, SIMD, parsers for regex and JSON lines, startup) is under [Smaller gains](#smaller-gains).

!!! note "About the code in this post"
    The snippets don't compare Rust with what 1.x did. They compare it with the fastest way Python has of doing each job. The Python ones start from `lines`, a list of the million lines. The Rust ones start from `text`, the whole file as one `&str`, and `lines`, a `Vec<&str>` of slices of it.

## 1. Compiled loops

1.x was not a careless program. It kept parsed rows and column widths between actions, sorted row numbers instead of rows, and batched streaming updates. The time went somewhere else.

### Where the load went in 1.x

<figure class="nl-fig">
<p class="nl-title">Loading a million rows in 1.x: the one call that splits a line is the shortest bar</p>
<div class="nl-bars">
<div class="nl-head"><span class="nl-lab">Where</span><span class="nl-note">Calls</span><span class="nl-of">Time in the function itself</span></div>
<div class="nl-row"><span class="nl-lab">The loop over the lines</span><span class="nl-note">1</span><span class="nl-track"><span class="nl-bar" style="--v:1.000"></span><span class="nl-val">3.9 s</span></span></div>
<div class="nl-row"><span class="nl-lab"><code>split_line</code>, which splits one line</span><span class="nl-note">1,000,001</span><span class="nl-track"><span class="nl-bar" style="--v:0.974"></span><span class="nl-val">3.8 s</span></span></div>
<div class="nl-row"><span class="nl-lab">A check of each cell, with <code>any()</code></span><span class="nl-note">1,000,001</span><span class="nl-track"><span class="nl-bar" style="--v:0.897"></span><span class="nl-val">3.5 s</span></span></div>
<div class="nl-row"><span class="nl-lab"><code>csv.writer.writerow</code></span><span class="nl-note">1,000,001</span><span class="nl-track"><span class="nl-bar" style="--v:0.410"></span><span class="nl-val">1.6 s</span></span></div>
<div class="nl-row"><span class="nl-lab"><code>str.strip</code></span><span class="nl-note">10,000,000</span><span class="nl-track"><span class="nl-bar" style="--v:0.333"></span><span class="nl-val">1.3 s</span></span></div>
<div class="nl-row"><span class="nl-lab"><code>str.replace</code></span><span class="nl-note">8,000,000</span><span class="nl-track"><span class="nl-bar" style="--v:0.308"></span><span class="nl-val">1.2 s</span></span></div>
<div class="nl-row"><span class="nl-lab"><code>len</code></span><span class="nl-note">10,000,000</span><span class="nl-track"><span class="nl-bar" style="--v:0.205"></span><span class="nl-val">0.8 s</span></span></div>
<div class="nl-row nl-hi"><span class="nl-lab"><code>str.split</code></span><span class="nl-note">1,000,000</span><span class="nl-track"><span class="nl-bar" style="--v:0.154"></span><span class="nl-val">0.6 s</span></span></div>
</div>
<figcaption>A profile of <code>nless --no-tui</code> in 1.18. The profiler more than doubles the run time, so read the proportions, not the seconds.</figcaption>
</figure>

`str.split` does the real work, and it is the shortest bar: 3% of the profile. Everything above it is Python code calling small C functions tens of millions of times. Each call is quick. The time goes to the interpreter getting from one call to the next.

### The same loop, compiled

To put a number on that, take the simplest loop a pager needs: find the widest cell in each column, so the table can be laid out.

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

The obvious way to hold a table is a list of rows, each a list of strings. nless 2.0 keeps the text of the file once, and for each cell it records where the cell starts and how long it is.

<figure class="nl-fig">
<p class="nl-title">The same row, held two ways</p>
<div class="nl-pair">
<div>
<p class="nl-what">1.x: an object for every cell</p>
<svg class="nl-svg" viewBox="0 0 360 204" role="img" aria-label="A row is a list of eight pointers. Each points to a separate string object somewhere else in memory, and each object has a 40-byte header in front of its characters."><defs><marker id="nl-arrow" viewBox="0 0 6 6" refX="5" refY="3" markerWidth="6" markerHeight="6" orient="auto"><path class="nl-tip" d="M0 0L6 3L0 6z"/></marker></defs><text class="nl-s" x="10" y="13">one row: a list of 8 pointers</text><rect class="nl-cellbox" x="10" y="21" width="27" height="18"/><circle class="nl-tip" cx="23.5" cy="30.0" r="2"/><rect class="nl-cellbox" x="37" y="21" width="27" height="18"/><circle class="nl-tip" cx="50.5" cy="30.0" r="2"/><rect class="nl-cellbox" x="64" y="21" width="27" height="18"/><circle class="nl-tip" cx="77.5" cy="30.0" r="2"/><rect class="nl-cellbox" x="91" y="21" width="27" height="18"/><circle class="nl-tip" cx="104.5" cy="30.0" r="2"/><rect class="nl-cellbox" x="118" y="21" width="27" height="18"/><circle class="nl-tip" cx="131.5" cy="30.0" r="2"/><rect class="nl-cellbox" x="145" y="21" width="27" height="18"/><circle class="nl-tip" cx="158.5" cy="30.0" r="2"/><rect class="nl-cellbox" x="172" y="21" width="27" height="18"/><circle class="nl-tip" cx="185.5" cy="30.0" r="2"/><rect class="nl-cellbox" x="199" y="21" width="27" height="18"/><circle class="nl-tip" cx="212.5" cy="30.0" r="2"/><path class="nl-ln" marker-end="url(#nl-arrow)" d="M23.5 30.0C23.5 50 15 44 15 58V65"/><path class="nl-ln" marker-end="url(#nl-arrow)" d="M50.5 30.0C50.5 50 58 44 58 58V111"/><path class="nl-ln" marker-end="url(#nl-arrow)" d="M77.5 30.0C77.5 50 87 44 87 58V65"/><path class="nl-ln" marker-end="url(#nl-arrow)" d="M104.5 30.0C104.5 50 164 44 164 58V111"/><path class="nl-ln" marker-end="url(#nl-arrow)" d="M131.5 30.0C131.5 50 187 44 187 58V65"/><path class="nl-ln" marker-end="url(#nl-arrow)" d="M158.5 30.0C158.5 50 268 44 268 58V111"/><path class="nl-ln" marker-end="url(#nl-arrow)" d="M185.5 30.0C185.5 50 307 44 307 58V65"/><path class="nl-ln" marker-end="url(#nl-arrow)" d="M212.5 30.0C212.5 50 150 44 150 58V157"/><rect class="nl-over" x="8.0" y="66" width="14" height="20"/><rect class="nl-data" x="24.0" y="66" width="15" height="20"/><text class="nl-mono" x="28.0" y="80">0</text><rect class="nl-over" x="51.0" y="112" width="14" height="20"/><rect class="nl-data" x="67.0" y="112" width="75" height="20"/><text class="nl-mono" x="71.0" y="126">name911860</text><rect class="nl-over" x="80.0" y="66" width="14" height="20"/><rect class="nl-data" x="96.0" y="66" width="48" height="20"/><text class="nl-mono" x="100.0" y="80">dept00</text><rect class="nl-over" x="157.0" y="112" width="14" height="20"/><rect class="nl-data" x="173.0" y="112" width="55" height="20"/><text class="nl-mono" x="177.0" y="126">city193</text><rect class="nl-over" x="180.0" y="66" width="14" height="20"/><rect class="nl-data" x="196.0" y="66" width="62" height="20"/><text class="nl-mono" x="200.0" y="80">31135.60</text><rect class="nl-over" x="261.0" y="112" width="14" height="20"/><rect class="nl-data" x="277.0" y="112" width="75" height="20"/><text class="nl-mono" x="281.0" y="126">2020-09-13</text><rect class="nl-over" x="300.0" y="66" width="14" height="20"/><rect class="nl-data" x="316.0" y="66" width="35" height="20"/><text class="nl-mono" x="320.0" y="80">idle</text><rect class="nl-over" x="143.0" y="158" width="14" height="20"/><rect class="nl-data" x="159.0" y="158" width="75" height="20"/><text class="nl-mono" x="163.0" y="172">some text…</text><path class="nl-ln" d="M150 179v9h5"/><text class="nl-s" x="158" y="192">a 40-byte header on every string</text></svg>
<p><strong>75 bytes</strong> a cell. A million rows: <strong>597 MB</strong>, built in <strong>923 ms</strong>.</p>
</div>
<div>
<p class="nl-what">2.0: the text once, and a position for every cell</p>
<svg class="nl-svg" viewBox="0 0 360 204" role="img" aria-label="The text of the file is kept once, in one block. Beside it is one array holding a start and a length for each cell, eight bytes a cell."><text class="nl-s" x="10" y="27">the text of the file, kept once</text><rect class="nl-data" x="10" y="36" width="340" height="24"/><text class="nl-mono" x="17" y="52" font-size="12" textLength="324.0" lengthAdjust="spacing">0,name911860,dept00,city193,31135.60,2020-09…</text><path class="nl-ln" d="M17.5 62v4H23.7v-4"/><path class="nl-ln" d="M20.6 66L39.0 126"/><rect class="nl-over" x="10" y="126" width="58" height="22"/><text class="nl-mono" x="39.0" y="141" text-anchor="middle">0, 1</text><path class="nl-ln" d="M31.9 62v4H102.9v-4"/><path class="nl-ln" d="M67.4 66L99.0 126"/><rect class="nl-over" x="70" y="126" width="58" height="22"/><text class="nl-mono" x="99.0" y="141" text-anchor="middle">2, 10</text><path class="nl-ln" d="M111.1 62v4H153.3v-4"/><path class="nl-ln" d="M132.2 66L159.0 126"/><rect class="nl-over" x="130" y="126" width="58" height="22"/><text class="nl-mono" x="159.0" y="141" text-anchor="middle">13, 6</text><path class="nl-ln" d="M161.5 62v4H210.9v-4"/><path class="nl-ln" d="M186.2 66L219.0 126"/><rect class="nl-over" x="190" y="126" width="58" height="22"/><text class="nl-mono" x="219.0" y="141" text-anchor="middle">20, 7</text><path class="nl-ln" d="M219.1 62v4H275.7v-4"/><path class="nl-ln" d="M247.4 66L279.0 126"/><rect class="nl-over" x="250" y="126" width="58" height="22"/><text class="nl-mono" x="279.0" y="141" text-anchor="middle">28, 8</text><rect class="nl-over" x="310" y="126" width="40" height="22"/><text x="330.0" y="141" text-anchor="middle">…</text><text class="nl-s" x="10" y="166">a start and a length for each cell: 8 bytes,</text><text class="nl-s" x="10" y="181">all of them side by side in one allocation</text></svg>
<p><strong>8 bytes</strong> a cell. A million rows: <strong>62 MB</strong>, built in <strong>45 ms</strong>.</p>
</div>
</div>
<div class="nl-key"><span class="nl-hi">The characters of the file</span><span>What is stored on top, for each cell</span></div>
<figcaption>The first row of the test file. On the left, every cell is a separate allocation with a 40-byte header, reached through a pointer. On the right, nothing is allocated for a cell at all.</figcaption>
</figure>

In code, the layout on the left is what `split` gives you:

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

And here is the layout on the right:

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

<figure class="nl-fig">
<p class="nl-title">Splitting a million lines: with a string per cell, Rust is no faster than Python</p>
<div class="nl-bars">
<div class="nl-head"><span class="nl-lab">1,000,000 lines into 8,000,000 cells</span><span class="nl-note">Memory held</span><span class="nl-of">Time</span></div>
<div class="nl-row"><span class="nl-lab">Python, list of lists of <code>str</code></span><span class="nl-note">597 MB</span><span class="nl-track"><span class="nl-bar" style="--v:1.000"></span><span class="nl-val">923 ms</span></span></div>
<div class="nl-row"><span class="nl-lab">Python, garbage collector off</span><span class="nl-note">597 MB</span><span class="nl-track"><span class="nl-bar" style="--v:0.368"></span><span class="nl-val">340 ms</span></span></div>
<div class="nl-row"><span class="nl-lab">Rust, <code>Vec&lt;Vec&lt;String&gt;&gt;</code>, system allocator</span><span class="nl-note">465 MB</span><span class="nl-track"><span class="nl-bar" style="--v:0.402"></span><span class="nl-val">371 ms</span></span></div>
<div class="nl-row"><span class="nl-lab">Rust, <code>Vec&lt;Vec&lt;String&gt;&gt;</code>, mimalloc</span><span class="nl-note">294 MB</span><span class="nl-track"><span class="nl-bar" style="--v:0.221"></span><span class="nl-val">204 ms</span></span></div>
<div class="nl-row nl-hi"><span class="nl-lab">Rust, positions</span><span class="nl-note">62 MB</span><span class="nl-track"><span class="nl-bar" style="--v:0.049"></span><span class="nl-val">45 ms</span></span></div>
</div>
<figcaption>Freeing the table afterwards takes 106 ms in Python, 47 to 158 ms for the Rust strings, and 0.1 ms for the positions.</figcaption>
</figure>

Two things to notice.

**Rust with Python's layout is not much faster than Python.** `str.split` is C. With the garbage collector out of the way ([more on that below](#no-garbage-collector-and-a-faster-allocator)), Python takes 340 ms and Rust takes 371 ms. Nine million small allocations cost about the same in any language.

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

When this went into the app, the search for `name0012` went from 106 ms to 17 ms. This only works when the pattern is plain text. A real regex is still tried on each cell.

## 3. Only the work that changed

The first two changes make each step faster. This one removes steps: work that 1.x repeated on every action, although nothing about it had changed. It matters most on a live stream, where it is the difference between keeping up and falling nearly two minutes behind.

### In 1.x, every action redid everything

In 1.x, every action ran the whole pipeline again: filter, time window, groups, column types, sort, put the cells in display order, mark the search matches, measure the columns. A search of a sorted view sorted it again.

<figure class="nl-fig">
<p class="nl-title">A search in 1.x: most of the time went to sorting rows that had not moved</p>
<div class="nl-stack-top"><span class="nl-hi" style="--v:40">The search itself: 40%</span><span style="--v:60">Sorting again: 60%</span></div>
<div class="nl-stack"><span class="nl-hi" style="--v:40"></span><span style="--v:33"></span><span style="--v:19"></span><span style="--v:8"></span></div>
<div class="nl-stack-pct"><span style="--v:40">40%</span><span style="--v:33">33%</span><span style="--v:19">19%</span><span style="--v:8">8%</span></div>
<figcaption>Samples of the app's stack during a search of a sorted view. Left to right: marking the matches (40%), making the sort keys again (33%), putting the cells back in display order (19%), and the sort itself (8%).</figcaption>
</figure>

Sixty percent of a search went to sorting rows that the search had not changed. Sorting had the same problem: a sort by a number column spent 15% of its time sorting, and the rest making keys and reordering cells.

This part is not Python's fault. A Python version that kept the sorted order between actions would have been much faster.

### In 2.0, a view is kept

A buffer in 2.0 holds the list of row numbers it shows, in order, along with the sort keys that put them there. An action changes only what it has to. A search reads that list and leaves it alone.

That leaves one hard case: a sorted view while new rows are still arriving.

### Merging new rows instead of re-sorting

Suppose a view of 995,000 rows is already sorted, and 5,000 more rows arrive. There is no need to sort a million rows again. Sort the 5,000, then merge them in:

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

<figure class="nl-fig">
<p class="nl-title">Adding 5,000 rows to 995,000 sorted ones: the merge only wins when the loop is compiled</p>
<div class="nl-bars nl-two">
<div class="nl-group">Python</div>
<div class="nl-row"><span class="nl-lab">Sort all of them again</span><span class="nl-track"><span class="nl-bar" style="--v:0.605"></span><span class="nl-val">204 ms</span></span></div>
<div class="nl-row"><span class="nl-lab">Sort the new ones, then merge</span><span class="nl-track"><span class="nl-bar" style="--v:1.000"></span><span class="nl-val">337 ms</span></span></div>
<div class="nl-group">Rust</div>
<div class="nl-row"><span class="nl-lab">Sort all of them again</span><span class="nl-track"><span class="nl-bar" style="--v:0.504"></span><span class="nl-val">170 ms</span></span></div>
<div class="nl-row nl-hi"><span class="nl-lab">Sort the new ones, then merge</span><span class="nl-track"><span class="nl-bar" style="--v:0.015"></span><span class="nl-val">4.9 ms</span></span></div>
</div>
<figcaption>Python's other options are no better: finding each row's place with <code>bisect</code> takes 600 ms, and appending then calling <code>list.sort()</code> takes 208 ms.</figcaption>
</figure>

In Python, the fastest way to add 5,000 rows to a sorted million is to sort the million again. The merge is a million steps of bytecode, and that loses to a full sort in C. So 1.x did the sensible thing for Python: once a sorted view had more than 1,000 rows, new lines made it build the view again from scratch.

In Rust, the merge is 35 times cheaper than the sort. So every buffer in 2.0 has two paths ([`src/buffer.rs`](https://github.com/mpryor/nothing-less/blob/main/src/buffer.rs)):

- `rebuild` makes the view from nothing.
- `update` filters only the new rows, makes keys only for them, and merges them in. Groups are updated in place.

A test, `streaming_equals_rebuild`, checks that `update` always ends up with exactly what `rebuild` would give.

### What that does to a live stream

Each version was given 300,000 rows, then 200,000 more over four seconds, which is 50,000 lines a second:

| | What happened |
|---|---|
| Python 1.18, plain view | All 200,000 lines were shown 7.1 s after the first was sent |
| Python 1.18, view sorted by amount | All shown after 111.6 s |
| Rust 2.0.0, with a sorted, a filtered and a grouped view open | Kept up, using 0.20 s of work for each second of input. The slowest batch of 5,000 lines took 82 ms |
| Rust 2.0.2, with the same three views open | Kept up, using 0.03 s of work for each second of input. The slowest batch took 9 ms |

This is a gain from design more than from the language. But it was the language that made the cheap path cheap enough to be worth writing.

## Smaller gains

The remaining changes each help one part of the program. They are measured below in the same way, but they are smaller, and several of them only work because of the three above.

| What changed | What it bought |
|---|---|
| [No garbage collector, and a faster allocator](#no-garbage-collector-and-a-faster-allocator) | The collector was 63% of Python's split. The allocator takes a fifth off the load |
| [Every core is used](#all-the-cores) | 2× to 5×, depending on the action |
| [Sort keys are plain numbers](#sort-keys-without-objects) | Keys are made 5× faster. With each key beside its row number, the sort is 4× faster on one core |
| [Delimiters are found 32 bytes at a time](#simd-a-block-at-a-time) | Commas are found 4× faster. With the layout changes around it, the load time halved |
| [Regex and JSON lines get their own parsers](#parsers-for-regex-and-json-lines) | Those lines are split about 9× faster |
| [There is no interpreter to start](#no-interpreter-to-start) | 271 ms of startup becomes 1.4 ms |

### No garbage collector, and a faster allocator

#### The collector

The second bar of the split figure in section 2 was the same Python code with the collector turned off:

```python
import gc

gc.disable()
rows = [line.split(",") for line in lines]     # 340 ms, was 923 ms
gc.enable()
```

CPython frees most objects by counting references to them. To catch objects that refer to each other in a circle, it also runs a collector, which starts every time 2,000 more container objects have been created than freed. Building a million lists starts it hundreds of times, and each time it walks lists that are all still in use.

That was 63% of the split. Python lets you turn the collector off around a bulk load, and 1.x never did.

#### Reference counts

Every time Python code touches a cell, it adds one to a counter in the object's header, and later subtracts it again. So even reading a table writes to memory all over the heap. In Rust, ownership is settled when the program is compiled, and reading a cell writes nothing.

Freeing is the same story. Dropping the Python table takes 106 ms, because nine million objects are freed one at a time. Dropping eight million positions is a single call.

#### The allocator

Not everything in nless is a position. The reader hands over blocks of text, the table grows as they arrive, and every view makes lists of row numbers and keys, often on every core at once. Swapping the allocator for [mimalloc](https://github.com/microsoft/mimalloc) is two lines:

```rust
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
```

| nless 2.0.2 on 1,000,000 rows | System allocator | mimalloc |
|---|---:|---:|
| First rows on screen | 29 ms | 19 ms |
| Every row loaded | 62 ms | 49 ms |
| Sort by a text column | 49 ms | 46 ms |
| Sort by a number column | 30 ms | 28 ms |
| Search | 13 ms | 12 ms |

It takes a third off the wait for the first rows and a fifth off the load. It does little for the rest, because the rest now allocates little.

That was not always so. In 2.0.0 a sort by a text column made a small list for each row (the name cut into text and number parts, so that `name2` sorts before `name10`), on every core at once. mimalloc took that sort from 996 ms to 548 ms. The better fix was to stop making the lists, which took it to 46 ms. A faster allocator helps code that allocates a lot, and so does allocating less.

### All the cores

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
| Load | 4,647 ms | 98 ms | 49 ms |
| Sort by text | 7,375 ms | 178 ms | 46 ms |
| Sort by number | 5,795 ms | 102 ms | 28 ms |
| Search | 10,464 ms | 59 ms | 12 ms |
| Filter | 5,813 ms | 59 ms | 21 ms |
| Group | 3,072 ms | 7.9 ms | 2.3 ms |

The cores give between 2× (the load) and 5× (the search). The middle column is the more telling one: on a single core, the Rust version is already 40 to 390 times faster than the Python one. Threads help, but most of the gain was there without them.

### Sort keys without objects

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
| Rust, 1 thread | 20 ms | 160 ms |
| Rust, 8 threads | 4.4 ms | 23 ms |

On one thread, Rust's sort is barely faster than Python's. `sorted` is C, and it has a fast path for a list of floats. The gains are elsewhere: making the keys without an object for each one is 5× faster, and using every core makes the sort 7× faster. In Rust that last step means writing `par_sort_by` where you had `sort_by`.

If this snippet takes 310 ms in Python, why did the same sort take 5.8 s in the 1.x app? Because of the pipeline in [section 3](#3-only-the-work-that-changed): a general key function called once per cell, and every row put back into display order afterwards.

#### A key beside each row number

That sort still has a slow step in it. Every comparison is handed two row numbers and looks up `keys[a]` and `keys[b]`, which are somewhere else in memory. It is the string-per-cell loop of [section 1](#1-compiled-loops) again, in a smaller form.

2.0.2 sorts pairs instead: a key, and next to it the row number it belongs to. A comparison reads the two pairs it was handed and nothing else.

```rust
pub fn sort_pairs(keys: &[f64], par: bool) -> Vec<u32> {
    // a u64 that orders as `total_cmp` orders the floats
    let bits = |k: f64| if k.to_bits() >> 63 == 0 { k.to_bits() | 1 << 63 } else { !k.to_bits() };
    let mut pairs: Vec<(u64, u32)> = keys.iter().enumerate().map(|(row, k)| (bits(*k), row as u32)).collect();
    if par { pairs.par_sort_unstable() } else { pairs.sort_unstable() }
    pairs.into_iter().map(|(_, row)| row).collect()
}
```

| Sort 1,000,000 row numbers by amount | 1 thread | 8 threads |
|---|---:|---:|
| Looking up each key | 160 ms | 23 ms |
| As (key, row number) pairs | 37 ms | 12 ms |

The order that comes out is the same, and the benchmark checks that it is.

Text columns get the same treatment in the app ([`src/sortkeys.rs`](https://github.com/mpryor/nothing-less/blob/main/src/sortkeys.rs)). Each name is written once as bytes that compare the way `name2` and `name10` should, and eight of those bytes sit beside the row number. Most comparisons end there. Only a tie in the eight bytes goes on to read the rest of the key.

### SIMD, a block at a time

SIMD instructions compare 16 or 32 bytes in one step. The first attempt to use them in nless gained nothing, and the second halved the load time. The difference was in how the question was asked.

#### Two ways to find a byte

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

#### What it did for the load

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

Together with handing lines over in blocks (section 2), this took the load of the million-row file from 141 ms to 70 ms.

Line ends are the opposite case from commas. They are far apart, so the reader uses `memchr` to find them, on the bytes as they were read and without copying them first. Cutting a million lines out of the input went from 84 ms to 26 ms.

### Parsers for regex and JSON lines

Two kinds of input gained nothing from finding bytes faster: lines cut up by a regex with groups, and lines of JSON. Each took about 1.7 µs per line, six times as long as a CSV line, and most of that time was inside a library. For one it was the regex engine, for the other the JSON parser.

Both libraries are correct, and both are general. A log file is a million lines that all look alike. So each kind of line got a fast path that handles the common shape, and passes anything it is not sure about back to the library.

#### Regex with groups

The `regex` crate can say very quickly whether a line matches. Saying where each group starts and ends is much slower, because it has to switch to an engine that carries the group positions along at every step.

But a log format is nearly always a simple pattern. `(\S+) (\d+),(.*?),(.*)` is a run of one kind of character, then a literal, then another run. So when you give nless a pattern, it tries to turn the pattern into a short list of steps like that ([`src/pattern.rs`](https://github.com/mpryor/nothing-less/blob/main/src/pattern.rs)), and runs the steps on each line:

- A run that cannot be followed by one of its own characters never has to give any back. `\S+` before a space is like that, and so is `\d+` before a comma. It becomes a single loop.
- A run that can, such as `.*?` before a comma, can only end where the next literal starts. `memchr` finds that place directly, where a regex engine would try every byte on the way.
- Anything else backtracks the way a textbook matcher does, with a limit on the work per line.

The pattern is read with `fancy-regex`'s own parser, so it means the same thing in both places. Look-arounds, backreferences, possessive groups, Unicode classes, lines that are not ASCII, and lines that hit the work limit all go to the regex engine as before.

#### JSON

`serde_json` read each line into a tree: a map with a `String` for every key and every value, built and thrown away for each line. Each value was then written out again as a cell. [`src/jsonrow.rs`](https://github.com/mpryor/nothing-less/blob/main/src/jsonrow.rs) walks the line once and builds nothing:

- A string with no escapes in it is a position in the line, as in section 2. So is a number that Python would print the same way.
- Log lines have the same keys in the same order. The text between two values, such as `,"status":"`, is the same on this line as on the last one, so it is compared with the last line's in one step and not parsed again.
- The end of a string is looked for 8 bytes at a time, with ordinary arithmetic on a `u64`.
- A nested list or object is written out once, in the form `json.dumps` would give it.

A key with an escape in it, a repeated key, `\u` in a string, `NaN`, and anything that is not valid JSON are left to `serde_json`, which has the last word on what is valid.

#### What they gained

| Split 1,000,000 lines, 1 thread | Library on every line | With the fast path |
|---|---:|---:|
| A regex of eight groups | 1,690 ms | 188 ms |
| The Spring Boot log format | 2,098 ms | 244 ms |
| A pattern with `.*?` in it | 3,752 ms | 142 ms |
| JSON, eight plain values | 1,673 ms | 171 ms |
| JSON with a list and an escaped string | 2,312 ms | 395 ms |

The ratios are about the same on eight threads. In the app, a file of a million JSON lines loads in 70 ms, and in 360 ms with the fast path switched off. A Spring Boot log of a million lines loads in 66 ms, and in 363 ms without. (`--no-tui` does not use these fast paths yet.)

How do you trust a hand-written parser? Each one is tested against its library on random input: 400 random patterns and every built-in log format against `fancy-regex`, and 60,000 random lines against `serde_json`. Both sides have to produce the same cells. Neither file has any `unsafe` in it.

### No interpreter to start

| | Python 1.18 | Rust 2.0 |
|---|---:|---:|
| `python -c pass` | 9.7 ms | |
| `import textual.app` | 169 ms | |
| `nless --version` | 271 ms | 1.4 ms |
| `nless --no-tui` on a file of 2,000 rows | 286 ms | 7.0 ms |

Before the Python version reads a byte, it imports about 600 modules. A pager is run at the end of a pipe many times a day, mostly on small inputs, and there this fixed cost is the entire wait.

## What changed after 2.0.0

Everything above was in 2.0.0, the first Rust release. Version 2.0.2 went back over the steps that were still slow. None of it is a new idea. Each change is one of the three at the top of this post, applied to a place that had been missed.

| On 1,000,000 rows | 2.0.0 | 2.0.2 |
|---|---:|---:|
| Every row loaded | 70 ms | 49 ms |
| Sort by a text column | 548 ms | 46 ms |
| Sort by a number column | 112 ms | 28 ms |
| Search | 17 ms | 12 ms |
| Filter a column by `^err` | 267 ms | 21 ms |
| Group the 250,000 filtered rows | 24 ms | 2.3 ms |
| A stream of 50,000 lines a second: work for each second of input | 0.20 s | 0.03 s |
| `--no-tui`, every row | 0.56 s | 0.10 s |

**Sort keys stopped being objects.** In 2.0.0 a sort key was an enum, and the key of a text column held a list of its text and number parts. A comparison followed two pointers and then branched on what kind of key it had found. Keys are now a `u64` for a number and plain bytes for text, sorted [beside their row numbers](#a-key-beside-each-row-number). This is section 2 again: the layout, not the algorithm.

**A filter stopped sharing its regex.** The threads of a filter all matched with one `Regex`. A `Regex` keeps scratch memory inside it, and when several threads use the same one, every thread but the first takes a lock to borrow some. That is why the filter gained only 1.3× from eight cores in 2.0.0. Each thread now has a copy of its own. That, and counting the values the filter prompt offers on every core, took the filter from 267 ms to 48 ms. Reading the cells in the order of the table and the dictionary below took it to 21 ms.

**A column of few values gets a dictionary.** A status column holds four different values in a million rows. The first time a large view filters or groups by a column with at most 256 values, nless stores those values once, and one byte for each row to say which it has. A regex filter then tests each value once, not each row, and a group-by compares bytes. In the table at the top, the filter builds the dictionary and the group after it finds it ready, which is how grouping 250,000 rows takes 2.3 ms. Nothing is built at load time, because doing it for every column cost a tenth of the load.

**Groups are found by hash, on every core.** A group-by used to keep every key as a string in one map, filled by one thread. Now the key cells of a row are hashed to 64 bits, the hash picks one of 64 maps, and the maps are filled in parallel. No key is stored. Two keys with the same hash are told apart by comparing against the cells of a row already in the group. Grouping the million rows by name, into 632,000 groups, went from 237 ms to 65 ms.

**Room for a file is made once.** The text of a file grew by doubling as it was read, and each doubling copied everything read so far. The size of a file is known before the first byte is read, so the room is now made once.

**A batch of a stream touches only what it changes.** This is section 3, taken further. The merge shown there writes the whole sorted view out again for every batch. Now the old keys move up in place, and a grouped view takes out only the groups a batch changed and puts those back. A batch is a few thousand rows, so it is also sorted on the thread that has it: handing so little to eight threads cost more than the work.

**Batch mode got the layout the app had.** `--no-tui` in 2.0.0 held a string for each line and each cell, and built the whole output before writing any of it. It now reads the file into one text, and splits, tests, sorts and writes a window of rows at a time, on every core. On a file of ten million rows and 15 columns, that is 1 s and 2 GB where it took over 12 s and 10.5 GB before.

The output did not change. The tests under [What it cost](#what-it-cost) held every one of these to the old answers, along with a new one that runs a stream with and without dictionaries and compares every tab.

## What made little difference

- **A faster hash function.** Rust's standard hash map uses a hash that is slow on purpose, to resist crafted keys. nless uses `ahash` in its place. Grouping a million rows by a column of 200 values takes 25 ms with the standard hash and 18 ms with `ahash`. Python's dictionaries are not far behind either: `Counter` does the same job in 103 ms.
- **Drawing.** Both versions draw only the rows that are on screen.

## What it cost

**More code.** The Rust version is 49,200 lines, of which 13,000 are tests. The Python version was 24,700 lines, with 20,400 lines of tests beside it. Some of the extra code is there only to match Python. 1.x defined what a cell looks like in terms of `str.strip`, `csv.reader`, `json.dumps` and the way Python prints a float, and all of that had to be reproduced by hand in `src/pyfmt.rs`.

**A lot of checking.** A rewrite that is faster and subtly different would be worse than no rewrite. Three sets of tests guard against that:

- Screens and batch output recorded from the Python version are compared with the Rust output (`tests/golden/`).
- Views are checked against the same query run in SQLite (`src/reconcile.rs`).
- `streaming_equals_rebuild` holds the streaming path to the rebuild path.

Each fast path (the SIMD scan, and the regex and JSON parsers) is tested against the general code it stands in for.

**A little `unsafe`.** It is of three kinds. Most of it is calls into the system: libc for the control socket, for ending a child process, for waiting on input, and for asking how much memory and processor time have been used, plus one call that asks the allocator to hand memory back. One line in batch mode skips a second UTF-8 check on text that was already checked a piece at a time. The rest is `src/scan.rs`, the SIMD code, which reads 16 or 32 bytes at a time through a raw pointer. Each of those reads comes after a check that the whole block is inside the text. A test runs every SIMD routine against the plain byte loop on 16,000 short inputs and requires the same answer. Everything else in this post comes from code the compiler checks.

## How it was measured

Everything ran on one machine: an Intel i7-9700K (8 cores), 15 GB of memory, Linux under WSL2, Python 3.13.6, and the release build of nless 2.0.2.

- **The file** has a million rows of eight columns: a row number, a name, a department, a city, an amount, a date, a status and a note. `scripts/rewrite-bench/gen.py` writes it.
- **The app timings** were taken inside the app, with no terminal attached. The Rust figures come from its own speed test (`src/perf_tests.rs`), which sends key presses to the app. The Python figures come from `py_app.py`, which runs the same steps through Textual's test pilot and waits for each result to appear.
- **Each app figure** is the best of two runs for Python, and of three or more for Rust. They barely moved between runs. Over twelve loads of the Rust version, the first rows appeared after 18 to 20 ms and the last after 48 to 53 ms.
- **The snippet timings** are the best of three to nine runs. The memory figures come from running one part by itself, because a part that runs after another is given memory the earlier one freed.
- **Drawing** is not in any of these numbers. Neither version draws rows that are off screen.

The gap is there without the interface, too. This is `--no-tui`, which reads the file and writes the result to another file:

| `nless --no-tui` on the same file | Python 1.18 | Rust 2.0.2 |
|---|---:|---:|
| Every row | 7.6 s | 0.10 s |
| Sorted by amount | 11.0 s | 0.17 s |
| Rows with status `error` | 5.90 s | 0.07 s |
| Grouped by department | 4.76 s | 0.07 s |

In 2.0.0 the first two rows took 0.56 s and 1.24 s. Batch mode was [rewritten for 2.0.2](#what-changed-after-200).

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
- The speed test of nless also prints the split and line-reading figures from the SIMD and parser sections (`split_ways` and `line_ends`).
