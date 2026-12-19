# Internals

How nless works inside, for anyone about to change it. `spec/` in the repository describes the behaviour itself in much more detail.

## From input to screen

```
stdin / file / command          UI thread
  input.rs  ── batches ──▶  app.rs ──▶ store.rs ──▶ buffer.rs ──▶ ui.rs
  (a thread each)           events      lines, cells   a tab's rows   drawing
```

Each input is read on its own thread and sent to the UI thread in batches. The UI thread owns all state, so there are no locks: between two draws it takes in what has arrived, parses it, and brings the views up to date. Work over many rows is split across the CPU cores and joined again before the thread goes on.

Other things that can take time also run on threads and report back with an event: writing a file, checking for a new version, and the control socket (`--listen`), whose requests are answered on the UI thread.

## Lines and cells

`store.rs` keeps every line of an input once, in one block of text. A *table* is those lines split one way. Its cells are not strings but positions in that text, apart from the few that differ from it, such as quoted CSV cells with escapes and JSON values.

A tab holds no copy of the rows. It is a query over a table, so opening a filtered tab from a filtered tab costs little, and nothing removed by a filter is lost to the tabs before it.

Lines can be taken out again (`limit.rs`): a row limit, `:drop`, or the user's answer when the memory runs short (`memory.rs` takes a reading of the process and of what the machine or cgroup has left, once a second). The oldest lines after the header go; the lines after them move down and are renumbered, and everything that holds the number of a line or a row is told (`store::moved`), so a table without those lines is the table it would be had they never been read, which is what the tests hold it to. `Lines::gone` counts them, and the status bar and row accounting show the count. A view is rebuilt from the rows that are left, so its counts are of those rows.

`ingest.rs` decides which lines are data: it finds the delimiter (`delimiter.rs`, `logformats.rs`), the header and any lines before it, counts the lines that don't fit, and changes the delimiter when a better one turns out to fit.

An input can hold several tables, one under another. A table read by its header ends at a blank line followed by lines that do not fit its columns, or at a title over a header of other columns (`table_under`); `Data::catch_up` applies the end as lines arrive, and `App::end_tables` opens a tab (a buffer, in the app's words) that starts there. On a stream the lines of the next table are rows of the one above until fifteen of them are in, then they are taken out: rows are never held back. Only the first lines that could start a table are looked at closely (`TABLE_CHECKS`), so a table of rows that do not fit their columns costs no more than one that does.

## A tab's rows

The rows a tab shows are always the result of these steps, in this order:

```
parsed rows → filters → time window → groups → column types → sort
```

`Buffer::rebuild` in `buffer.rs` runs exactly that. `Buffer::update` takes in only the rows that arrived since the last call and must give the same result. When you change one, check the other: the streaming tests compare them.

## Numbers that can be trusted

- Arithmetic is decimal, not binary floating point (`dec.rs`).
- Row accounting (`=`, `stats.rs`) counts the view again from its source lines, and says where every line went.
- A recipe (`recipe.rs`) holds how a view was built, with hashes of its input and result, and can be replayed.
- `reconcile.rs` builds random views and the same queries in SQLite, and the two must agree.

## Compatibility with the Python version

nless was a Python app up to 1.18.0. Config files, sessions, views and recipes have the same format. Some modules exist to match what Python does: `pyfmt.rs` and `pyjson.rs` for text and JSON, `difflib.rs` for "did you mean" hints, and `textual.rs` for the look of the widgets.

The expected screens and output in `tests/golden/` come from the Python version. `tests/golden/divergences.txt` lists the cases that differ on purpose, with the reason.
