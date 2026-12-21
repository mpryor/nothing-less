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

A limit on the memory (`--max-memory`) is a line limit that is worked out from readings. `App::fit_memory` takes what the process holds, less what the rows fill (`Data::filled`), as what nless takes without rows, and its lowest value as the room the rows cannot have. The rows take more than they fill (room to grow into, pages the allocator keeps), and how much more is read while they only grow. What is left of the limit, less a ninth for the lines between two cuts and a twentieth for error, is shared by the streams and turned into lines (`Stream::fits`), and `apply_limit` holds each stream to that as it does to a line limit. Three things keep a fast input from going over between readings: the readers wait while more than a small part of the limit is on its way to the app (`input::Gate`), a frame takes no more than that, and a reading is taken for every sixteenth of the limit that comes in. A long list that is moved to grow is held twice while it is, so the room for all the lines that will fit is taken once, early (`Data::room_for`), it is not given back as lines go, and no more lines are let in than it has room for. mimalloc keeps freed memory for a while, which a reading would count, so `memory::give_back` (`mi_collect`) is called before each one.

A limit can stop reading in place of dropping (`--at-limit pause`, `limit::AtLimit`). Then `apply_limit` drops nothing, and `App::pump` takes from a batch only the lines there is room for (`App::room_left`): the rest of the batch, and every batch, pace mark and end of input that comes after it, wait in order in `App::stalled` and are tried first at the next pump. What waits there is still counted as on its way by `input::Gate`, so the readers stop once a few megabytes are held back, and a pipe's writer blocks behind them. There is one queue and one gate, so every input waits when one is full. Under a line limit that drops, the same gate keeps a file from being read whole into the channel before its oldest lines go.

An input can be closed (`:disconnect`, `App::disconnect`; or at a limit, `AtLimit::Close`, `App::close_full`). `input::Gate::close` marks it, and its reader ends wherever it is: before a read it waits in `poll` on the pipe a tenth of a second at a time (`input::readable`), since a read of a pipe whose writer is quiet could not be told to stop. The reader sends the lines it had read whole and then drops its end: stdin has `/dev/null` put over it (`dup2`, so that descriptor 0 stays taken), a command's pipe is dropped and the command sent SIGTERM (`input::end_child`), and a file is no longer followed. A followed file has said `Done` at its end already, so `input::Ended` says whether it is still to be sent: a second one would end a merged stream an input early. At a limit the stream stalls first as for `pause`; `close_full` then closes the input of the first batch in `App::stalled`, and `pump` counts the lines of a closed input that are past the limit (`limit::Closed::past`) in place of holding them.

`:prof` (`prof.rs`) is a stream with no input (`Stream::own`): once a second, after the memory is read, `App::prof_tick` takes a `Reading` and pushes it as a line of CSV, so the readings are a table that every view works on. The loop gives it what only the loop knows: `App::pump` the lines and bytes it took, `run_loop` how long each turn worked and drew (`Prof::turn`). The memory of the parts comes from the sampled `filled` of the lines, tables and views, which is cheap enough for every second. The limits leave an `own` stream be (`App::kept` gives it none, `rows_filled` counts it as empty, `App::reading` does not see it), and a session does not save its group. The log of an agent (`agents.rs`) is an `own` stream too: `App::handle_control` answers a request and `App::log_request` pushes what it was as a line of CSV. The first tab of the agent's group shows it, and the views the agent makes are tabs of that group on the stream of the input. The feed's tab of `:prof` (`Tab::panel`) is drawn by `prof::draw` in place of the table: a bar for each number of the newest reading, and the last `KEPT` readings as marks beside it; `:prof table` (`Prof::table`) draws the table.

`ingest.rs` decides which lines are data: it finds the delimiter (`delimiter.rs`, `logformats.rs`), the header and any lines before it, counts the lines that don't fit, and changes the delimiter when a better one turns out to fit.

An input can hold several tables, one under another. A table read by its header ends at a blank line followed by lines that do not fit its columns, or at a title over a header of other columns (`table_under`); `Data::catch_up` applies the end as lines arrive, and `App::end_tables` opens a tab (a buffer, in the app's words) that starts there. On a stream the lines of the next table are rows of the one above until fifteen of them are in, then they are taken out: rows are never held back. Only the first lines that could start a table are looked at closely (`TABLE_CHECKS`), so a table of rows that do not fit their columns costs no more than one that does.

## A tab's rows

The rows a tab shows are always the result of these steps, in this order:

```
parsed rows → filters → time window → groups → column types → sort
```

`Buffer::rebuild` in `buffer.rs` runs exactly that. `Buffer::update` takes in only the rows that arrived since the last call and must give the same result. When you change one, check the other: the streaming tests compare them.

A column with at most 256 different values gets a dictionary the first time a large view filters on it, groups by it or counts its values (`Table::dict` in `store.rs`): the values, and one byte per row saying which. A filter then tests each value once instead of each row, and a group-by compares bytes. Nothing is built at load, and a column with more values is left alone. The result must be the same with and without it: `a_dictionary_changes_nothing_that_is_shown` in `live_tests.rs` checks that as rows arrive and are dropped.

## Numbers that can be trusted

- Arithmetic is decimal, not binary floating point (`dec.rs`).
- Row accounting (`=`, `stats.rs`) counts the view again from its source lines, and says where every line went.
- A recipe (`recipe.rs`) holds how a view was built, with hashes of its input and result, and can be replayed.
- `reconcile.rs` builds random views and the same queries in SQLite, and the two must agree.

## Compatibility with the Python version

nless was a Python app up to 1.18.0. Config files, sessions, views and recipes have the same format. Some modules exist to match what Python does: `pyfmt.rs` and `pyjson.rs` for text and JSON, `difflib.rs` for "did you mean" hints, and `textual.rs` for the look of the widgets.

The expected screens and output in `tests/golden/` come from the Python version. `tests/golden/divergences.txt` lists the cases that differ on purpose, with the reason.
