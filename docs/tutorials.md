# Tutorials

These tutorials walk through real-world workflows with sample data you can copy and paste. Each tutorial builds on the basics and introduces progressively more advanced features.

!!! tip "Jumping to columns with `c`"
    In any tutorial, press `c` to open a column picker and jump directly to a column by name. This is much faster than scrolling with `h` / `l` when your data has many columns.

---

## 1. Terminology

Before diving in, here are the core concepts you'll encounter throughout nless.

### Buffers

A **buffer** is a single view of data. When you open a file, nless creates a buffer to display it. Buffers are like tabs — you can have several open at once and switch between them.

Buffers are created automatically when you:

- **Filter** (`f` / `F` / `e` / `E`) — a new buffer opens showing only the matching (or excluded) rows
- **Drill into a pivot** (++enter++ on a grouped row) — a new buffer opens with the detail rows behind that group
- **Create one manually** (`N`) — a fresh buffer from the original data

Switch between buffers with `L` (next) and `H` (previous), or press `1`–`9` to jump directly. Press `q` to close the current buffer. When the last buffer is closed, nless exits.

Each buffer maintains its own independent state — sort order, search position, column visibility, and scroll position. This means you can have one buffer sorted by price while another is filtered to a specific customer, without them interfering with each other.

### Buffer Groups

A **buffer group** is a collection of related buffers. When you first open a file, nless creates a group to hold its buffers. Groups let you keep separate data sources organized.

New groups are created when you:

- **Open a file** (`O`) — creates a group with a `📄` icon
- **Run a shell command** (`!`) — creates a group with a `⏵` icon indicating a streaming source
- **Start nless with a file argument** — the initial group

Switch between groups with `}` (next) and `{` (previous). Press `R` to rename a group for easy identification.

Within a group, buffers work as described above — filter, pivot, and create new buffers, all scoped to that group's data.

### Other Key Terms

| Term | Meaning |
|------|---------|
| **Delimiter** | The character or pattern used to split each line into columns. Auto-detected for CSV, TSV, JSON, and space-aligned formats. Change with `D`. |
| **Column delimiter** | A secondary delimiter applied to a single column to split it into sub-columns (`d`). Supports `json`, `kv` (key=value pairs), regex, and string delimiters. A naming wizard prompts you to rename each new column after splitting. Columns that look splittable show a `⑃` label in the header. |
| **Pivot / Unique key** | Mark columns with `U` to group rows by their values, adding a `count` column. Multiple `U` presses create composite keys. |
| **Filter** | A regex applied to a column (or all columns) to show only matching rows. |
| **Exclude filter** | The inverse — hides rows matching the pattern. |
| **Pinned column** | A column frozen to the left side of the screen with `m`. Pinned columns stay visible during horizontal scrolling — useful for keeping identifiers (timestamp, name, ID) in view while exploring wide datasets. Shown with a `P` label in the header. |
| **Tail mode** | Keeps the cursor pinned to the bottom so you always see the latest data as it streams in (`t`). |
| **Highlights** | New rows from streaming sources appear highlighted in green. Press `x` to clear. |
| **Limit** | A ceiling on the lines or the memory nless holds from a stream (`--max-lines`, `--max-memory`, `:limit`). At the limit the oldest lines go, or reading waits, or the input is closed. |
| **Mark** | A letter given to a row so that you can jump back to it (`:mark a`, then `'a`). |
| **Row accounting** | A recount of the view from its source lines, showing where every line went and whether the numbers on screen add up (`=`). |
| **Recipe** | A file that says how a view is made from its input (`:recipe`). `nless --replay` rebuilds the view from it and checks the result. |

---

## 2. Exploring a CSV

Create a file called `orders.csv`:

```csv
order_id,customer,product,quantity,price,status
1001,alice,widget,3,9.99,shipped
1002,bob,gadget,1,24.99,pending
1003,alice,widget,1,9.99,shipped
1004,carol,gizmo,2,14.99,cancelled
1005,bob,widget,5,9.99,shipped
1006,dave,gadget,2,24.99,pending
1007,alice,gizmo,1,14.99,shipped
1008,carol,widget,4,9.99,pending
1009,dave,gizmo,3,14.99,shipped
1010,bob,gadget,1,24.99,cancelled
```

Open it:

```bash
nless orders.csv
```

**Navigate the data:**

- `j` / `k` to move up and down
- `h` / `l` to move left and right
- `g` to jump to the first row, `G` to jump to the last
- `0` to jump to the first column, `$` to jump to the last
- `c` to open a column picker — select a column by name to jump straight to it

**Search for a value:**

1. Press `/`, type `alice`, press ++enter++
2. The first match is highlighted. Press `n` to jump to the next match, `p` to go back.

**Filter to a specific customer:**

1. Press `c` and select `customer` to jump to that column
2. Press `f`, type `bob`, press ++enter++
3. A new buffer opens showing only Bob's orders
4. Press `q` to close the filtered buffer and return to the original

**Quick filter by cell value:**

1. Move the cursor to a cell that says `shipped`
2. Press `F` — the column is instantly filtered to only `shipped` rows

**Sort a column:**

1. Press `c` and select `price` to jump to the price column
2. Press `s` to sort ascending (indicated by `▲`)
3. Press `s` again to sort descending (`▼`)
4. Press `s` once more to clear the sort

!!! tip "Numbers sort as numbers"
    nless reads a column as numbers, dates or text and sorts it that way: `9` comes before `120`, and in a text column `web-2` comes before `web-10`. A cell that is not a number in a column of numbers, such as `n/a`, comes after the numbers. See [How a column is ordered](keybindings.md#how-a-column-is-ordered).

**Column aggregations:**

1. Press `c` and select `quantity` to jump to that column
2. Press `a` — a notification shows count, distinct, sum, avg, min, and max for the visible rows
3. Try filtering first (`f` on `status` for `shipped`), then press `a` again — aggregations update to reflect only filtered rows

**Exclude rows:**

1. Press `c` and select `status`
2. Press `e`, type `cancelled`, press ++enter++
3. Cancelled orders are excluded from the view

---

## 3. Pivoting and Grouping

Using the same `orders.csv` from above:

```bash
nless orders.csv
```

**Group by a single column:**

1. Press `c` and select `status` to jump to it
2. Press `U` — the data is deduplicated by `status`, and a `count` column appears on the left
3. The view automatically focuses on just the key and count columns, hiding the rest so you can see the summary clearly

    You should see something like:

    | count | status    |
    |-------|-----------|
    | 5     | shipped   |
    | 3     | pending   |
    | 2     | cancelled |

    !!! tip "Streaming with pivots"
        If you're watching live data (e.g. `kubectl get pods -w | nless`), the hidden columns automatically reappear when new lines arrive, so you see the full row detail alongside updated counts.

**Drill into a group:**

1. With the cursor on the `shipped` row, press ++enter++
2. A new buffer opens showing all 5 shipped orders with full detail

**Composite keys — group by multiple columns:**

1. Start from the original data (press `q` to go back to earlier buffers)
2. Press `c` and select `customer`, then press `U`
3. Press `c` and select `status`, then press `U` again
4. Now data is grouped by the combination of `customer` + `status`

    | count | customer | status  |
    |-------|----------|---------|
    | 3     | alice    | shipped |
    | 1     | bob      | pending |
    | ...   | ...      | ...     |

This is equivalent to `SELECT customer, status, COUNT(*) FROM orders GROUP BY customer, status`.

**Totals and averages per group:**

1. Start from the original data again and group by `status` (`U` on the `status` column)
2. Type `:agg sum(quantity), avg(price)` and press ++enter++
3. A new buffer opens with a column for each, after the key:

    | count | status    | sum(quantity) | avg(price) |
    |-------|-----------|---------------|------------|
    | 5     | shipped   | 13            | 11.99      |
    | 3     | pending   | 7             | 19.99      |
    | 2     | cancelled | 3             | 19.99      |

4. Press `s` on `sum(quantity)` to sort the groups by it

This is `SELECT status, COUNT(*), SUM(quantity), AVG(price) FROM orders GROUP BY status`. The functions are `sum`, `avg`, `min`, `max` and `distinct`.

!!! tip "When a cell isn't a number"
    Sums add the cells that are numbers, as decimals, and leave the rest out. If a `quantity` cell held `n/a` or `$5`, nless would warn you when the buffer opens and name an example, and `=` would list how many cells were left out. See [Aggregates per group](keybindings.md#aggregates-per-group).

---

## 4. Working with JSON Lines

Create a file called `events.jsonl`:

```json
{"ts":"2025-03-01T10:00:00Z","event":"login","user":{"id":1,"name":"alice"},"meta":{"ip":"10.0.0.1","browser":"firefox"}}
{"ts":"2025-03-01T10:05:00Z","event":"purchase","user":{"id":2,"name":"bob"},"meta":{"ip":"10.0.0.2","browser":"chrome"}}
{"ts":"2025-03-01T10:10:00Z","event":"login","user":{"id":3,"name":"carol"},"meta":{"ip":"10.0.0.3","browser":"safari"}}
{"ts":"2025-03-01T10:15:00Z","event":"logout","user":{"id":1,"name":"alice"},"meta":{"ip":"10.0.0.1","browser":"firefox"}}
{"ts":"2025-03-01T10:20:00Z","event":"purchase","user":{"id":2,"name":"bob"},"meta":{"ip":"10.0.0.2","browser":"chrome"}}
{"ts":"2025-03-01T10:25:00Z","event":"login","user":{"id":4,"name":"dave"},"meta":{"ip":"10.0.0.4","browser":"firefox"}}
```

Open it:

```bash
nless events.jsonl
```

nless auto-detects JSON and parses each line into columns: `ts`, `event`, `user`, `meta`.

**Extract nested fields with `J`:**

1. Press `c` and select `user` to jump to that column
2. Press `J` — a dropdown appears listing the nested keys
3. Select `user.name` — a new column is added with just the user's name
4. Press `c` and select `meta`, then press `J` and select `meta.ip`

You now have flat columns for `user.name` and `meta.ip` alongside the original nested data.

**Extract nested fields with column delimiter:**

1. Press `c` and select `user`
2. Press `d`, type `json`, press ++enter++
3. All keys inside `user` (`id`, `name`) are extracted as new columns at once

**Filter and group the extracted data:**

1. Press `c` and select `user.name`, then press `f`, type `bob`, press ++enter++ — filtered to Bob's events
2. Press `q` to return, then press `c` to select `event` and press `U` to see event counts per type

---

## 5. Parsing Logs with Regex Capture Groups

Regex named capture groups let you define column structure with a pattern. This is one of the most powerful features in nless.

Create a file called `access.log`:

```
2025-03-01 10:00:01 GET /api/users 200 45ms
2025-03-01 10:00:02 POST /api/orders 201 120ms
2025-03-01 10:00:03 GET /api/users/42 200 38ms
2025-03-01 10:00:04 DELETE /api/orders/99 403 12ms
2025-03-01 10:00:05 GET /api/health 200 5ms
2025-03-01 10:00:06 POST /api/users 400 67ms
2025-03-01 10:00:07 GET /api/orders 200 89ms
2025-03-01 10:00:08 PUT /api/users/42 200 55ms
2025-03-01 10:00:09 GET /api/orders/100 404 15ms
2025-03-01 10:00:10 POST /api/orders 500 230ms
```

Open and parse with a regex delimiter:

```bash
nless access.log
```

The default delimiter may split on spaces, but you can get structured columns using regex named capture groups:

1. Press `D` to change the delimiter
2. Enter this regex:

    ```
    (?P<date>\d{4}-\d{2}-\d{2}) (?P<time>\d{2}:\d{2}:\d{2}) (?P<method>\w+) (?P<path>\S+) (?P<status>\d+) (?P<duration>\d+)ms
    ```

3. Press ++enter++

The data is now parsed into clean columns: `date`, `time`, `method`, `path`, `status`, `duration`.

**Analyze the structured data:**

- Press `c` and select `status`, then press `f` and type `^[45]` to match 4xx and 5xx status codes
- Press `c` and select `duration`, then press `s` to sort by response time
- Press `c` and select `method`, then press `U` to see request counts per HTTP method

You can also set the regex delimiter directly from the CLI:

```bash
nless -d '(?P<date>\d{4}-\d{2}-\d{2}) (?P<time>\d{2}:\d{2}:\d{2}) (?P<method>\w+) (?P<path>\S+) (?P<status>\d+) (?P<duration>\d+)ms' access.log
```

### The Regex Wizard

Writing `(?P<name>...)` for every group is tedious. nless has a built-in regex wizard that lets you write unnamed groups and then name them interactively.

1. Press `D` and enter a regex with unnamed groups:

    ```
    (\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2}) (\w+) (\S+) (\d+) (\d+)ms
    ```

2. The wizard detects unnamed groups and prompts you to name each one in order:
    - "Name for group 1 (`\d{4}-\d{2}-\d{2}`):" → type `date`
    - "Name for group 2 (`\d{2}:\d{2}:\d{2}`):" → type `time`
    - "Name for group 3 (`\w+`):" → type `method`
    - ...and so on

3. After naming all groups, the wizard transforms the regex into the named version and applies it

The wizard validates each name — it must start with a letter or `_`, contain only letters, digits and `_`, and can't duplicate an existing group name. Press ++escape++ or submit an empty name to cancel.

The wizard also works with column delimiters (`d`), so you can use unnamed groups when splitting a column too.

---

## 6. Splitting Columns

A column delimiter (`d`) breaks one column into several. It can be a regex with capture groups, a string such as `&`, `kv` for key=value pairs, `json`, or a log format, and a split can be undone.

Create a file called `requests.csv`:

```csv
id,request,response_time
1,GET /api/users?page=1&limit=10,45ms
2,POST /api/orders?ref=abc,120ms
3,GET /api/users/42?fields=name,38ms
4,DELETE /api/sessions?token=xyz,12ms
5,PUT /api/users/42?role=admin&notify=true,55ms
```

```bash
nless requests.csv
```

**Split the request column with a regex:**

1. Press `c` and select `request`
2. Press `d` to apply a column delimiter
3. Enter the regex:

    ```
    (?P<method>\w+) (?P<path>[^?]+)\?(?P<query>.*)
    ```

4. Press ++enter++

The `request` column is now split into `method`, `path`, and `query` columns.

**Go further — split the query string:**

1. Press `c` and select the new `query` column
2. Press `d`, type `&`, press ++enter++
3. The parameters are split into `query-1` and `query-2`, and nless asks what to call each of them:

    ```
    Column 1/2 — Enter: keep "query-1", or type new name (sample: "page=1"):
    ```

    Type a name and press ++enter++, or press ++enter++ alone to keep the one it suggests. A regex with named groups is not asked about, since its groups are the names.

**Undo a split:**

1. Press `u`. The last split is undone: the two columns made from `query` are gone
2. Press `u` again. `method`, `path` and `query` go as well, and the table is as it was when the file was opened

**Split key=value pairs:**

Logs often carry their detail as `key=value` pairs. The `kv` delimiter makes a column of each key. Create a file called `audit.csv`:

```csv
time,service,detail
08:00:01,api,user=alice action=login ms=42
08:00:07,api,user=bob action=checkout ms=310
08:00:09,worker,job=email-17 queue=mail ms=95
08:00:15,api,user=carol action=login ms=38
08:00:21,api,user=alice action=checkout ms=280
08:00:30,worker,job=report-3 queue=batch ms=1200
```

```bash
nless audit.csv
```

1. Press `c` and select `detail`
2. Press `d`. The first suggestion is `kv`, with its confidence and the keys nless found in the column: `user, action, ms, job, queue`. The choices are rated on the column's values, the likeliest first, and the table previews the highlighted one
3. Press ++enter++ on `kv`. The columns `user`, `action`, `ms`, `job` and `queue` are added after `detail`. A row without a key has an empty cell in its column: the `worker` rows have no `user`

**Whole lines of pairs:** when each line is nothing but `key=value` pairs, as in many application logs, split the lines themselves: press `D` and choose `kv`. nless lists it first when the lines hold pairs. Every key in the lines read so far becomes a column, in the order the keys first appear. A line without pairs is not a row, and `~` shows it. A quoted value keeps its spaces: `msg="started up"` gives `started up`. Keys that first appear in lines that arrive later get no column: press `D` and choose `kv` again to add them.

**Split a column with a log format:**

Tools such as `stern` put the pod and container in front of each log line. Split those off first, then let a log format read the rest:

1. Press `D` and enter `(\S+) (\S+) (.*)`. Name the columns `pod`, `container` and `message`
2. Move to `message` and press `d`. The log formats that match its values come first, with a confidence
3. Choose one, such as **HAProxy HTTP**, or type its name. Your saved formats are there too

As you move through the suggestions, or type a delimiter or regex, the table shows the rows around the cursor the way it would split them. Nothing changes until you press ++enter++.

`message` stays, so lines the format does not match are still there, with the new columns empty. A new column whose name is taken gets the split column's name in front, such as `message.status`.

---

## 7. Kubectl and Aligned Output

nless works well with space-aligned output from tools like `kubectl`, `docker`, and `ps`.

```bash
kubectl get pods -A | nless
```

Or simulate with this sample data — create a file called `pods.txt`:

```
NAMESPACE     NAME                        READY   STATUS    RESTARTS   AGE
default       nginx-7c5b4f6b9-abc12       1/1     Running   0          5d
default       redis-6d8f7a3c2-def34       1/1     Running   2          12d
kube-system   coredns-5c98db65d4-ghi56     1/1     Running   0          30d
kube-system   etcd-master                  1/1     Running   0          30d
monitoring    prometheus-8b7c6d5e4-jkl78   1/1     Running   1          7d
monitoring    grafana-9a8b7c6d5-mno90      0/1     Pending   0          1d
logging       fluentd-4e3d2c1b0-pqr12      1/1     Running   3          20d
logging       elasticsearch-sts-0          1/1     Running   0          20d
```

```bash
nless pods.txt
```

nless auto-detects the double-space-aligned format. If it doesn't, press `D` and enter two spaces (`  `) as the delimiter.

**Useful workflows:**

- Press `c` and select `NAMESPACE`, then press `f` and type `monitoring` to see only monitoring pods
- Press `c` and select `STATUS`, then press `U` to see a count of pods in each status
- Press `c` and select `RESTARTS`, then press `s` to find pods with the most restarts
- Press `c` and select `STATUS`, then press `e` and type `Running` to see non-running pods

### Several tables in one output

Some commands print one table under another: `kubectl get all` prints the pods, then the services, then the deployments, each with its own header; `netstat -an` prints the connections and then the UNIX sockets, each under a title.

```bash
kubectl get all | nless
```

nless opens each table in a buffer of its own. The first stays in view, and a notice says where it ends:

```
Table ends at line 4: the table under it is in the buffer “table 2”
```

A buffer is named by the title above its table (`Active UNIX domain sockets`) or, without one, `table 2`, `table 3`. Press `L` and `H` to move between them, or a buffer's number. To start on another table, name it:

```bash
kubectl get all | nless --table 2
```

Each buffer has its own columns, filters and sort. The lines of the other tables are in the first buffer's `~` view, and `D` → `raw` shows the whole output as it was printed. A table ends at a blank line followed by lines that are not laid out like its rows, or at a title over a header of other columns. Up to ten tables of an input are opened.

---

## 8. Raw Pager Mode

When nless can't detect a delimiter — or when you just want to browse a file as plain text — it switches to **raw pager mode**. Raw mode uses a virtual-rendering pager optimized for speed: it handles million-line files without the overhead of column parsing.

### When raw mode activates

Raw mode activates automatically when:

- The input has no consistent delimiter (e.g. source code, config files, free-form logs)
- You explicitly pass `--raw` on the command line

You can also switch any buffer to raw mode (and back) with `D`. While you choose or type a delimiter there, the table shows the first lines split by it. Scroll it with ++page-up++, ++page-down++ and ++shift++ with an arrow key, or the mouse. Nothing changes until you press ++enter++.

### Browsing unstructured text

Create a file called `app.conf`:

```
# Application configuration
[server]
host = 0.0.0.0
port = 8080
workers = 4

[database]
url = postgresql://localhost:5432/mydb
pool_size = 10
timeout = 30

[logging]
level = INFO
format = %(asctime)s %(levelname)s %(message)s
file = /var/log/app.log
```

```bash
nless app.conf
```

nless detects no consistent delimiter and opens in raw mode. The background is subtly tinted to indicate you're in raw mode rather than tabular mode.

**Navigate the file:**

- `j` / `k` to scroll line by line
- `g` to jump to the top, `G` to the bottom
- `ctrl+d` / `ctrl+u` to page down and up
- `←` / `→` or `h` / `l` to scroll horizontally for long lines, `$` to the end of the line and `0` back to its start

**Search within raw text:**

1. Press `/`, type `database`, press ++enter++
2. Press `n` to jump to the next match, `p` to go back

### Switching from raw to structured

Raw mode is a starting point — you can switch to a structured delimiter at any time.

Create a file called `mixed.log`:

```
=== Server Startup Log ===
Generated at: 2025-03-01 08:00:00
Environment: production
---
timestamp,level,message,user,ip
2025-03-01 08:00:01,INFO,server started,system,10.0.0.1
2025-03-01 08:00:15,INFO,GET /api/health,system,10.0.0.1
2025-03-01 08:01:22,WARN,rate limit exceeded,alice,10.0.0.50
2025-03-01 08:01:45,ERROR,internal server error,bob,10.0.0.51
2025-03-01 08:02:10,INFO,GET /api/users,alice,10.0.0.50
2025-03-01 08:02:33,ERROR,database timeout,carol,10.0.0.52
```

```bash
nless mixed.log
```

nless detects the CSV data and skips the preamble header lines automatically, parsing `timestamp`, `level`, `message`, `user`, `ip` as columns. If you'd rather see the raw text:

1. Press `D` and select `raw` — the file is shown as plain text with no column splitting
2. Press `D` again and select `,` — the data is re-parsed as CSV

This round-trip between raw and structured views is useful when you need to see the original text alongside the parsed data.

### Forcing raw mode from the CLI

For large files where you don't need column parsing, `--raw` skips delimiter inference entirely:

```bash
nless --raw /var/log/syslog
```

This is the fastest way to browse a file — nless loads data incrementally and renders only the visible lines, so even a million-line file is responsive immediately.

### Data without a header

Some output has no header line: `mount`, `du -sh *`, `wc -l *`, `/proc/meminfo`, an export of numbers.

```bash
du -sh /var/log/* | nless
```

When the first line is a row like the ones under it, nless keeps it as a row and names the columns `col1`, `col2` and so on. A notice says so when the data opens. Use those names where a column is asked for, as in `-s col1=desc`.

nless only does this when the first line gives it away: it holds a value that could not name a column (a size, a path, a timestamp) in a column of such values, or a word that nearly every line has in the same place. A first line of plain words over plain words is taken as the header, as before.

When nless reads the first line wrongly, say which it is. On the command line, `--no-header` makes the first line a row and `--header` makes it the header, in the TUI and with `--no-tui`:

```bash
nless --no-header names.csv
cut -d, -f1,3 names.csv | nless --no-tui --no-header -s col1=asc
```

In the TUI, press `^` to read the first line the other way, and again to go back (`:header` and `:noheader` say which). The choice stays when you change the delimiter, and a saved session or recipe keeps it.

---

## 9. Live Streaming

nless can ingest data in real-time from pipes and shell commands. As new lines arrive, they are **highlighted in green** so you can instantly distinguish fresh data from what was already on screen. Once you've reviewed the new data, press `x` to clear the green highlights and reset everything to normal.

### Streaming from a pipe

Pipe a long-running command directly into nless:

```bash
kubectl get events -w | nless
```

Or try it locally:

```bash
ping localhost | nless
```

New lines appear at the bottom highlighted in green. Press `t` to enable **tail mode** — the cursor stays pinned to the bottom so you always see the latest data as it arrives. When the green highlighting becomes distracting, press `x` to reset it — the next batch of new lines will be highlighted fresh.

### Streaming with `!` shell commands

You can also launch streaming commands from inside nless without leaving the app:

1. Open any file: `nless orders.csv`
2. Press `!` and type:

    ```
    tail -f /var/log/syslog
    ```

3. A new buffer group opens (indicated by `⏵` in the group name) and lines stream in, highlighted in green as they arrive
4. Press `t` to enable tail mode and follow the output
5. Press `x` to reset the green highlights once you've seen the new data
6. Press `}` / `{` to switch between buffer groups, or `L` / `H` to switch buffers within a group

### Monitoring a live log with structure

Stream a log and apply a regex delimiter to parse it on the fly:

```bash
tail -f /var/log/nginx/access.log | nless
```

1. Wait for a few lines to arrive (they appear in green)
2. Press `D` and enter a regex to structure the data:

    ```
    (?P<ip>\S+) \S+ \S+ \[(?P<time>[^\]]+)\] "(?P<method>\w+) (?P<path>\S+) \S+" (?P<status>\d+) (?P<bytes>\d+)
    ```

3. All existing and future lines are parsed into columns
4. Press `t` for tail mode — new lines continue arriving, now structured and highlighted in green
5. Press `x` to clear the highlights, then press `c` and select `status`, press `f` and type `^5` to filter to 5xx errors in real-time

### Watching Kubernetes pods

```bash
kubectl get pods -A -w | nless -d '  '
```

1. The initial pod list loads as normal text
2. As pods change state, new lines stream in highlighted in green
3. Press `x` to reset highlights after reviewing the changes
4. Press `c` and select `STATUS`, then press `U` to pivot by status — the view focuses on just `STATUS` and `count`
5. When a new line arrives, all columns reappear automatically with updated counts, and the new row is highlighted in green
6. Press `t` to tail and watch changes as they happen

### Running multiple streams side by side

You can open several streaming commands in separate buffers:

1. Start with: `kubectl get pods -w | nless`
2. Press `!` and type `kubectl get events -w` — a second buffer opens with the event stream
3. Press `!` and type `tail -f /var/log/app.log` — a third buffer opens
4. Each `!` command opens in its own buffer group — switch between groups with `}` / `{`
5. Each group streams independently, with new lines highlighted in green — press `x` in any buffer to reset its highlights

### Opening additional files with `O`

You can open more files without leaving nless:

1. Start with: `nless orders.csv`
2. Press `O` and type the path to another file (autocomplete suggests files in the current directory)
3. A new buffer group opens (indicated by `📄` in the group name)
4. Press `}` / `{` to switch between groups
5. Press `R` to rename a group for easy identification

### Streaming JSON logs

Many applications emit structured JSON logs. nless handles these in real-time:

```bash
docker logs -f my-app | nless
```

If each log line is a JSON object, nless auto-detects the format and parses fields into columns. As new JSON lines stream in:

1. They appear highlighted in green with fields already parsed
2. Press `c` and select `level` (or whatever your log level field is called)
3. Press `f` and type `error` to filter to errors — the filter applies to new lines as they arrive too
4. Press `J` on a nested field to extract it as a column

---

## 10. Endless Streams and Memory

A stream such as `kubectl get events -w` or `tail -f` never ends, and nless keeps every line it reads, so the longer it runs the more memory it takes. Nothing is dropped unless you say so. This tutorial goes through the ways of saying so.

To have a stream that never ends, create a script called `requests.sh` that writes about 2,000 lines a second:

```sh
#!/bin/sh
awk 'BEGIN {
  print "n,path,status,ms"
  while (1) {
    n++
    printf "%d,/api/%s,%d,%d\n", n, (n % 3 ? "orders" : "users"), (n % 10 ? 200 : 500), n % 977
    if (n % 200 == 0) { fflush(); system("sleep 0.1") }
  }
}'
```

```bash
chmod +x requests.sh
```

### Keep the newest lines

```bash
./requests.sh | nless --max-lines 10k
```

The row count climbs to 10,000 and stays there. From then on the oldest lines go as new ones come, and the status bar counts them:

```
Dropped: 29,400 oldest lines (limit 10,000, --max-lines)
```

The limit can be changed while the stream runs:

1. Type `:limit 5k` and press ++enter++. Only the newest 5,000 lines are kept, and the older ones are dropped at once
2. Type `:limit` alone to be told what limits there are
3. Type `:limit off`. The row count grows again

A number alone is a number of lines, and can be written `100000`, `100k` or `2m`.

### Limit the memory instead

How many lines are too many depends on how long they are. A limit on the memory leaves that sum to nless:

1. Type `:limit 200mb`. nless keeps itself to about 200 MB: it works out how many lines fit, and the oldest go as new ones come
2. Type `:limit` to see how many lines fit at the moment

A size ends in `mb` or `gb`. On the command line it is `--max-memory 200mb`. Both kinds of limit can be set together, and the one that keeps fewer lines counts.

### Keep the first lines and stop

A limit that drops gives you the *last* lines of a stream. To keep the *first* ones, have nless stop reading at the limit:

1. Type `:limit 10k pause`. Nothing is dropped. Reading stops once 10,000 lines are held (at once, when there are already more), and the status bar says `Full: reading waits`
2. Type `:drop`. The rows read so far are cleared, the next 10,000 are read, and reading waits again
3. Type `:limit 20k`. The limit is raised, and nless reads on until it is reached
4. Type `:limit drop`. The limit goes back to letting the oldest lines go, and the stream runs again

While reading waits, `requests.sh` is not stopped and loses nothing: it blocks in the middle of a write until nless reads again.

To start that way, add `--at-limit pause`:

```bash
./requests.sh | nless --max-lines 10k --at-limit pause
```

Until the limit is reached the status bar shows `Limit: reading pauses at 10,000 lines`.

### Pause, resume and disconnect

1. Type `:pause`. Reading stops where it is, and the status bar shows `Paused (:resume)`. The script waits, as it does at a full limit
2. Type `:resume`. Reading goes on, and no line was lost
3. Type `:disconnect`. The input is closed for good, and the status bar shows `Disconnected (:disconnect)`

A paused input keeps its writer waiting: the program on the other end of the pipe sits there holding whatever it holds, such as a connection to a cluster. `:disconnect` lets it go. The rows read so far stay to work with, the writer gets a broken pipe the next time it writes (as it does from `head`), and nothing more is read. It cannot be connected again: `:resume` answers `Reading is not paused`.

A limit can do the same when it is reached:

```bash
./requests.sh | nless --max-lines 10k --at-limit disconnect
```

You get the first 10,000 lines, as from `head -n`, and the script ends. The status bar says `Disconnected at the limit`, with the number of lines that had been read past it and were not kept.

| You want | Command line | While it runs |
|----------|--------------|---------------|
| The newest N lines, always | `--max-lines 100k` | `:limit 100k` |
| As many of the newest lines as fit | `--max-memory 500mb` | `:limit 500mb` |
| The first N lines, and more when you ask | `--max-lines 100k --at-limit pause` | `:limit 100k pause` |
| The first N lines, and the writer let go | `--max-lines 100k --at-limit disconnect` | `:limit 100k disconnect` |

### Make a limit the default

A limit typed with `:limit` lasts for the run. To have one in every run, save it:

1. Type `:set max-lines 100k`. nless answers `Saved max_lines: the newest 100,000 lines of each input are kept`, and the limit is in your config file
2. `:set max-memory 500mb` and `:set at-limit pause` save the other two choices
3. `:set max-lines off` takes the saved limit out again

`--max-lines` on the command line goes before the saved limit, and `--max-lines 0` turns it off for one run.

### See what nless holds

1. Type `:memory`. A notice says how much memory nless holds and how much is left, what takes it (the lines, the columns split from them, the views), whether it is growing, the limits that are set and how many lines they have dropped
2. Type `:prof`. A tab named `prof` opens with a bar for each reading, taken once a second: memory and what fills it, lines read, text waiting to be taken in, processor time, and how long the main loop worked and drew
3. Type `:prof table` to see the same readings as rows, one a second, to sort, filter or write out like any other table. `:prof` shows the bars again
4. Press `q` to close the tab

Each bar is explained under [Memory](keybindings.md#memory).

### When no limit is set

nless watches its own memory against what the machine, or the container's memory limit, has left:

- At about 75% it warns you and names the commands above
- At about 90%, while an input is still being read, it asks what to do: keep the newest half, drop the rows, pause, or carry on
- At about 97% it pauses reading and asks again. The input waits, nothing is lost, and `:resume` reads on

!!! tip "Dropped lines are in no count"
    Counts, sums and pivots cover the lines nless holds. When lines have been dropped, row accounting (`=`) says how many:

    ```
    5,001 lines read from the input
      −1 header  → 5,000 left
      note: 4,000 older lines were dropped (row limit or :drop) and are in no count here
    ✓ reconciles: view shows 5,000 rows
    ```

    Batch mode (`--no-tui`) reads the whole input and takes no limit: `--max-lines` and `--max-memory` are errors there.

---

## 11. Reshaping Data with Column Visibility

Create a file called `employees.csv`:

```csv
id,first_name,last_name,email,department,title,salary,start_date,office,phone
1,alice,smith,alice@co.com,engineering,senior engineer,120000,2020-03-15,NYC,555-0101
2,bob,jones,bob@co.com,marketing,manager,95000,2019-07-01,SF,555-0102
3,carol,williams,carol@co.com,engineering,staff engineer,140000,2018-01-10,NYC,555-0103
4,dave,brown,dave@co.com,sales,account exec,85000,2021-06-20,CHI,555-0104
5,eve,davis,eve@co.com,engineering,junior engineer,90000,2023-01-05,NYC,555-0105
6,frank,miller,frank@co.com,marketing,director,130000,2017-04-12,SF,555-0106
7,grace,wilson,grace@co.com,sales,manager,100000,2020-11-30,CHI,555-0107
8,hank,moore,hank@co.com,engineering,manager,135000,2019-02-18,NYC,555-0108
```

```bash
nless employees.csv
```

**Filter columns to focus on what matters:**

With 10 columns, scrolling to find the right one is slow. Use `c` to jump directly:

1. Press `C` to filter columns
2. Type `name|department|salary` and press ++enter++
3. Only columns matching the regex are shown

To show all columns again, press `C` and type `all`.

**Pin columns to keep them visible:**

With wide datasets, important columns like `first_name` scroll off screen as you explore. Pin them to the left:

1. Press `c` and select `first_name`, then press `m` — the column moves to the left and stays fixed while other columns scroll
2. Press `c` and select `department`, then press `m` — now both `first_name` and `department` are pinned
3. Scroll right with `l` — pinned columns stay visible with a separator on the left, while unpinned columns scroll normally
4. To unpin, press `c` to jump to a pinned column and press `m` again

Pinned columns show a `P` label in the header so you can tell which columns are frozen.

**Reorder columns:**

1. Press `c` and select `salary` to jump straight to it
2. Press `<` to move it left, `>` to move it right
3. Rearrange columns to your preferred layout — pinned columns can be reordered among themselves, but can't be moved past the pinned/unpinned boundary

**Combine with other features:**

1. Press `C` and type `department|title|salary` to focus
2. Press `c` and select `salary`, then press `s` to sort by compensation
3. Press `c` and select `department`, then press `U` to see employee counts per department
4. Press ++enter++ on `engineering` to see all engineers

---

## 12. Exporting Results

After filtering, sorting, and reshaping data, you can export the current view.

```bash
nless orders.csv
```

1. Press `c` and select `status`, then press `f` and type `shipped`
2. Press `c` and select `quantity`, then press `s` to sort
3. Press `W`, type `shipped-orders.csv`, press ++enter++

The output format is inferred from the file extension:

| Extension | Format |
|-----------|--------|
| `.csv` | CSV (comma-separated) |
| `.tsv` | TSV (tab-separated) |
| `.json`, `.jsonl` | JSON Lines (one object per row) |
| `.txt`, `.log` | Raw (tab-separated, no header) |
| `.md`, `.markdown` | Markdown table |
| `.html` | HTML table |
| anything else | CSV (default) |

So `shipped-orders.json` would write JSON Lines, `shipped-orders.tsv` would write tab-separated, and `shipped-orders.md` a Markdown table to paste into a pull request or a wiki.

**Copy a single cell:**

Move the cursor to any cell and press `y` to copy its contents to the clipboard.

**Write to stdout:**

Press `W` and type `-` to write to stdout and exit — useful for piping nless output to other tools:

```bash
nless data.csv  # filter/sort interactively, then W and -
```

---

## 13. Live Debugging a Web Server

This tutorial combines live streaming, regex parsing, and interactive analysis. Start a log stream in one terminal:

```bash
# Simulate a live access log (or use a real one)
while true; do
  echo "$(date '+%Y-%m-%d %H:%M:%S') $(shuf -n1 -e GET POST PUT DELETE) /api/$(shuf -n1 -e users orders health sessions) $(shuf -n1 -e 200 200 200 201 400 404 500) $(shuf -n1 -e 5 12 45 89 120 230)ms"
  sleep 1
done > /tmp/live-access.log &
```

Now open it with nless:

```bash
tail -f /tmp/live-access.log | nless
```

1. Lines stream in and are **highlighted in green** as they arrive
2. Press `D` and enter the regex to structure the data:

    ```
    (?P<date>\S+) (?P<time>\S+) (?P<method>\w+) (?P<path>\S+) (?P<status>\d+) (?P<duration>\d+)ms
    ```

3. Press `t` to enable tail mode — you're now watching structured data scroll by in real-time
4. Press `c` and select `status`, then press `f` and type `^[45]` — you're filtering to errors live
5. New lines still stream in (highlighted in green), but only errors pass the filter
6. Press `c` and select `path`, then press `U` — the view focuses on `path` and `count` so you can see which endpoints are failing most
7. As new errors stream in, all columns reappear with updated counts and the new rows highlighted in green
8. Press ++enter++ on a path to drill into the specific errors for that endpoint
9. Press `W` and type `errors.csv` to snapshot the current errors to a file

---

## 14. Time Windows and Arrival Timestamps

When working with streaming data, you often want to focus on recent activity. nless records an arrival timestamp for every row and lets you filter by time window.

### Viewing arrival timestamps

Start a streaming source:

```bash
ping localhost | nless
```

1. Wait for a few lines to arrive
2. Press `A` to toggle the `_arrival` column — it appears pinned on the left, showing the UTC timestamp (with millisecond precision) when each row was received
3. Press `A` again to hide it

### Filtering by time window

The `@` key lets you show only rows that arrived within a time window of now:

1. Press `@` and type `30s` to show only the last 30 seconds of data
2. Rows older than 30 seconds are filtered out
3. Supported formats: `30s`, `5m`, `1h`, `2h30m`, `2d`, or a plain number (treated as minutes)
4. To clear the time window, press `@` and type `0`, `off`, `clear`, or `none`

### Rolling time windows

Append `+` to make the window rolling — it continuously re-evaluates to drop expired rows:

1. Press `@` and type `1m+`
2. The window automatically refreshes every few seconds, dropping rows older than 1 minute
3. The status bar shows the active window duration

This is useful for monitoring dashboards where you want a sliding view of the last N minutes of activity.

### Combining time windows with other features

Time windows work alongside filters, sorts, and pivots:

1. Start with: `kubectl get events -w | nless`
2. Press `@` and type `5m+` to see only the last 5 minutes (rolling)
3. Press `c` and select `TYPE`, then press `f` and type `Warning` to narrow to warnings
4. Press `c` and select `REASON`, then press `U` to pivot — you're now watching a live count of warning reasons in the last 5 minutes

### Column-based time windows

Instead of filtering by arrival time, you can filter by parsed timestamps in a column. This is useful for log files with a timestamp column where you want "the last 5 minutes of the log" rather than "rows that arrived in the last 5 minutes."

Create a file called `server.log`:

```csv
timestamp,level,service,message
2024-01-15 09:50:00,INFO,auth,User login
2024-01-15 09:55:00,WARN,gateway,High latency detected
2024-01-15 09:58:00,ERROR,billing,Payment timeout
2024-01-15 10:00:00,INFO,auth,Token refreshed
2024-01-15 10:02:00,INFO,gateway,Request completed
2024-01-15 10:04:00,ERROR,auth,Invalid credentials
```

```bash
nless server.log
```

1. nless auto-detects `timestamp` as a DATETIME column
2. Press `@` and type `timestamp 5m` — only rows within the last 5 minutes of the log's timestamps are shown (relative to the max timestamp in the column, not wall clock)
3. Press `@` and type `off` to clear

The autocomplete suggests column-prefixed durations (e.g. `timestamp 5m`, `timestamp 15m+`) for any detected DATETIME column.

### Counting rows per stretch of time

A time window narrows the view to recent rows. To see how activity is spread over time, group the rows into time buckets instead.

Using the same `server.log`:

1. Type `:bucket timestamp 5m` and press ++enter++ — each row is counted in the five-minute stretch its timestamp falls in, in time order:

    ```
     count │ timestamp_5m
     ──────┼─────────────────────
         1 │ 2024-01-15 09:50:00
         2 │ 2024-01-15 09:55:00
         3 │ 2024-01-15 10:00:00
    ```

2. Move to the `09:55:00` row and press ++enter++ on the `timestamp_5m` cell to see the two rows it counted
3. Press `q` to go back, then `=` to check that every row of the file is in a bucket

The bucket comes from the clock time written in the cell, never from your machine's time zone, so the counts are the same wherever the file is read. A row whose timestamp can't be read is kept in a group of its own and nless tells you how many there are. See [Time buckets](keybindings.md#time-buckets) for the sizes and timestamp formats.

If you are watching a stream that has no timestamp column, type `:bucket _arrival 1m` instead to count rows by the minute in which nless read them.

### Timestamp format conversion

You can convert a timestamp column to a different display format. This creates a new buffer with the converted values — sort, filter, and search all work on the converted output.

Using the same `server.log`:

1. Press `@` and type `timestamp -> relative` — timestamps become `2h ago`, `5m ago`, etc.
2. Press `q` to close the converted buffer
3. Press `@` and type `timestamp -> %H:%M:%S` — timestamps become `09:50:00`, `09:55:00`, etc.
4. Press `q` to close

**Convert to epoch:**

1. Press `@` and type `timestamp -> epoch` — timestamps become Unix epoch seconds

**With timezone conversion:**

1. Press `@` and type `timestamp -> UTC>US/Eastern %H:%M:%S` — converts from UTC to Eastern time
2. The autocomplete suggests common timezones when you type `>`

The autocomplete after `->` shows format options with example output (e.g. `iso → 2024-01-15T10:30:00`, `relative → 2h ago`).

### From the command line

You can also set a time window on startup:

```bash
kubectl get events -w | nless --tail -w '5m+'
```

Column-based windows work from the CLI too:

```bash
nless server.log -w 'timestamp 5m'
```

---

## 15. Auto-Detecting Log Formats

nless detects common log formats when it opens your data, and applies the right regex delimiter. Press `D` to choose another. This saves you from manually writing regex patterns for well-known formats like syslog, Apache access logs, Spring Boot, and more.

### Opening a log

Create a file called `syslog.log`:

```
Jan  5 14:23:01 myhost sshd[12345]: Accepted publickey for deploy from 10.0.0.5 port 52341
Jan  5 14:23:02 myhost sshd[12345]: pam_unix(sshd:session): session opened for user deploy
Jan  5 14:23:03 myhost cron[999]: (root) CMD (/usr/bin/cleanup --force)
Jan  5 14:24:00 myhost kernel: TCP: out of memory -- consider tuning tcp_mem
Jan  5 14:24:01 myhost systemd[1]: Starting Daily apt download activities...
```

```bash
nless syslog.log
```

1. nless samples the data, matches it against 22 built-in log formats, and detects "Syslog (RFC 3164)"
2. The data is parsed into columns: `timestamp`, `host`, `process`, `pid`, `message`
3. The status bar shows `delim: Syslog (RFC 3164)` instead of a raw regex

### Choosing another layout

Press `D` to see every way nless can split the lines: the delimiters, your saved formats and the built-in ones, and what you typed there before, in one list sorted by confidence. Type to narrow the list to a name, such as `sys` for the syslog formats, or type a delimiter or a regex that is not in it.

The confidence comes from a sample of lines from across the data. It is the share of lines that fit, lowered when the match could be an accident. For example, a delimiter scores higher when there is a header row, and a format nless made up from the data scores lower than a built-in one. Of two saved formats that both match, the one with more columns scores higher.

As you move through the list with ++up++ and ++down++, the table shows the first 200 lines the way the highlighted one would split them, and so it does for a delimiter you type. Nothing changes until you press ++enter++, which applies it and clears the filters and sort; ++escape++ goes back to the view you had. Scroll the preview with ++shift++ and the arrows, ++page-up++ and ++page-down++, or the mouse.

### Logs behind a prefix

Container tools put something in front of each line, such as the pod and container. `D` lists these prefixes too, alone and together with each saved or built-in format that matches the rest of the line:

```
 93%  stern + HAProxy HTTP (pod, container, host, client_ip, client_port +19)
 85%  stern (pod, container, message)
```

When the lines carry the mark of one of these tools, such as a pod name as Kubernetes makes them, nless opens them this way without being asked, with the first of these that `D` would list. Two plain words in front of a line are not enough for that.

With a pair like the first, lines the format does not match are kept, with their text in the `unparsed` column. When both parts have a column of the same name, the prefix's gets `log_` in front.

nless knows the output of `stern` (also with `-A`), `kubectl logs --prefix`, `docker compose logs` and CRI log files, and the timestamps these add with `-t` or `--timestamps`. For any other prefix, split it off with `D` and then use `d` on the rest, as in [tutorial 6](#6-splitting-columns-with-regex-capture-groups).

Type to filter the list. If nless picked the wrong format, this is the way back.

Now you can use all the usual tools — filter by `host`, sort by `process`, pivot by `pid`, search within `message`.

### Supported formats

nless detects these log formats automatically:

- **Web servers** — Apache/nginx Combined and Common, NGINX error logs, HAProxy HTTP, HTTPS and TCP logs
- **System logs** — Syslog RFC 3164 (BSD) and RFC 5424
- **Java/Spring** — Spring Boot / Logback, ISO 8601 + Level + Logger
- **Python** — `WARNING:root:message` format and `timestamp - logger - LEVEL - message` format
- **Go** — stdlib `log` package, Logrus / slog text output
- **Ruby/Rails** — Rails Logger format
- **PHP/Laravel** — Monolog format
- **Rust** — env_logger format
- **Elixir** — Elixir Logger format
- **C#/.NET** — ASP.NET Core logger format
- **AWS** — CloudWatch / Lambda log format
- **Generic** — ISO 8601 timestamps with level, bracket timestamp formats

CSV files and other tables with a header row keep their own columns, even when a broad saved format matches their lines.

### Saving custom log formats

If your application uses a non-standard log format, you can save it, and nless will detect it from then on:

1. Press `D` and enter a regex that matches your log format (named or unnamed capture groups both work — the regex wizard will help you name any unnamed groups)
2. After the delimiter is applied, nless prompts: `Enter name to save format or press <ESC> to skip`
3. Type a name (e.g. "My App Log") and press ++enter++

When nless has guessed a format (**Auto-detected**), you can save it without writing a regex:

1. Press `D` and choose **Auto-detected**, also when it is the one in use
2. Type a name for the format and press ++enter++, or press ++escape++ to leave it unsaved
3. nless goes through the columns one by one, with a sample value of each. Type a new name, or press ++enter++ to keep the one it made up. ++escape++ keeps the rest as they are

The format is saved after the last column. Renaming a column clears the filters and sort. Names can hold letters, digits and underscores; spaces become underscores.

The format is saved to `~/.config/nless/log_formats.json` and will be checked first (with higher priority) the next time you open matching data. See [Custom Log Formats](configuration.md#custom-log-formats) for details on editing the file directly.

---

## 16. Pipe Workflows

nless can participate in Unix pipelines — not just as a data sink, but as a middle stage where you interactively explore, filter, and transform data before passing it downstream.

### Batch mode with `--no-tui`

Use `--no-tui` to skip the TUI entirely. nless reads the data, applies any CLI transforms (`-f`, `-s`, `-u`, `-c`, `-F`), and writes the result to stdout:

```bash
# Filter and sort a CSV, output as TSV
nless data.csv --no-tui -f 'status=shipped' -s 'date=desc' -o tsv
```

```bash
# Extract specific columns from JSON lines
cat events.jsonl | nless --no-tui -c 'timestamp|level|message' -o json
```

```bash
# Convert timestamps to epoch and output as JSON
nless events.csv --no-tui -F 'timestamp -> epoch' -o json
```

```bash
# Convert timestamps to a short time format
cat events.csv | nless --no-tui -F 'timestamp -> %H:%M'
```

Batch mode reads a file the way the TUI does. A line is a row when it splits into as many cells as the header; other lines are left out of the output, never padded or cut to fit, and reported on stderr:

```
nless: 3 lines left out: not 5 columns like the header (first: line 1042)
```

In the TUI the same lines are in the `~` view, and `=` counts them.

A log is read by its format, as in the TUI, and the format is named on stderr:

```bash
nless --no-tui -f 'status=500' -c 'ip|path|status' access.log
```

```
nless: detected log format: Apache/nginx Combined
```

Give `-d` (`-d raw` for the lines as they are, `-d ' '` to split at spaces) to read it another way.

Of an output that holds several tables, batch mode writes the first and says where it ends. `--table` picks another:

```bash
kubectl get all | nless --no-tui --table 2 -o json
```

```
nless: the table ends at line 4: the 4 lines under it are another table, left out (--table 2 reads it)
```

A number past the last table is an error (`nless: --table 4: the input has 3 tables`) and nothing is written.

### Interactive pipe mode

When stdout is a pipe but no CLI transforms are specified, nless opens the TUI normally. When you quit (`q`), the current buffer is automatically written to stdout:

```bash
# Explore interactively, then pipe the result to another tool
nless orders.csv | sort -t, -k2 | uniq
```

The status bar shows **⇥ Pipe (N rows) · Q to send** to remind you that output goes to the pipe on quit. Press `Q` to quit immediately — in pipe mode this sends the current buffer to stdout; outside pipe mode it's a quick way to exit without closing tabs one-by-one.

### Auto-batch detection

When stdout is a pipe **and** CLI transforms are present, nless automatically uses batch mode (no TUI):

```bash
# Auto-batch: stdout is a pipe + transforms present
cat data.csv | nless -f 'region=US' -s 'revenue=desc' | head -10
```

To override auto-batch and force the TUI open (so you can explore before piping), use `--tui`:

```bash
cat data.csv | nless --tui -f 'region=US' -s 'revenue=desc' | head -10
```

### Output formats

Control the output format with `--output-format` / `-o`:

| Format | Description |
|--------|-------------|
| `csv` | (default) Comma-separated values with header row |
| `tsv` | Tab-separated values with header row |
| `json` | One JSON object per line (JSON Lines) |
| `raw` | Original lines as-is, no column parsing |
| `markdown` | A Markdown table, with the columns padded to line up |
| `html` | An HTML `<table>` |

```bash
nless --no-tui -f status=shipped -o markdown orders.csv
```

```
| order_id | customer | product | quantity | price | status  |
| -------- | -------- | ------- | -------- | ----- | ------- |
| 1001     | alice    | widget  | 3        | 9.99  | shipped |
| 1003     | alice    | widget  | 1        | 9.99  | shipped |
| 1005     | bob      | widget  | 5        | 9.99  | shipped |
| 1007     | alice    | gizmo   | 1        | 14.99 | shipped |
| 1009     | dave     | gizmo   | 3        | 14.99 | shipped |
```

---

## 17. Multiple Regex Highlights

nless lets you pin multiple search patterns as persistent colored highlights, making it easy to visually distinguish different patterns in your data simultaneously.

Using the `app.log` from the previous tutorial, or any log file:

```bash
nless app.log
```

**Pin search terms as highlights with color picker:**

1. Press `/`, type `ERROR`, press ++enter++ — matches are highlighted with the search style
2. Press `+` — a color picker appears with 8 colors (red, orange, yellow, green, cyan, purple, pink, blue-grey)
3. Select **red** — ERROR is pinned as a red persistent highlight, and the search clears
4. Press `/`, type `WARN`, press ++enter++ — WARN matches are highlighted
5. Press `+`, select **orange** — WARN is pinned as an orange highlight
6. Both ERROR (red) and WARN (orange) are now visible simultaneously

**Navigate between highlight matches:**

1. Press `-` — a list of pinned highlights appears, each showing its match count and 🎨 / 🗑 options
2. Select **ERROR (3)** — ERROR becomes the active search, and the cursor jumps to the first match
3. Press `n` to jump to the next ERROR match, `p` for the previous one
4. Press `-` again, select **WARN** — now `n`/`p` navigate between WARN matches instead

**Recolor a highlight:**

1. Press `-` and select **🎨 ERROR** — a color picker appears
2. Select **yellow** — ERROR is now highlighted in yellow instead of red

**Remove a single highlight:**

1. Press `-` and select **🗑 WARN** — a confirmation prompt appears
2. Select **Yes** — the WARN highlight is removed, ERROR remains

**Clear all highlights:**

Press `+` when no search is active to clear all pinned highlights at once.

---

## 18. Sessions

Sessions let you save and restore your **complete workspace** — all buffer groups, filters, sort order, column visibility, highlights, delimiter, search terms, cursor position, and more — tied to a specific data source. When you reopen the same file, nless can auto-restore the session so you pick up exactly where you left off.

Using the `app.log` from the previous tutorials, or any data file:

```bash
nless app.log
```

**Save a session:**

1. Set up your view — apply some filters, sort a column, pin a few highlights
2. Press `S` — the session menu opens
3. Select **Save current session…** — a text prompt appears
4. Type `error-investigation` and press ++enter++ — the session is saved to `~/.config/nless/sessions/error-investigation.json`

**Load a session:**

1. Press `S` — the session menu shows your saved sessions (sorted by most recently used) with their data sources and group counts
2. Select **error-investigation** — all your filters, sort, highlights, search term, cursor position, and column settings are restored

**Auto-restore on file open:**

1. Close nless and reopen the same file: `nless app.log`
2. nless detects a saved session matching this file and prompts: "Session 'error-investigation' found for this file. Load it?"
3. Select **Yes** — your full workspace is restored automatically

**Load from CLI:**

```bash
nless --session error-investigation app.log
```

This skips the prompt and loads the session directly.

**Use it on another file of the same kind:**

A session can be loaded on any file with the same columns, such as the log of the next day:

```bash
nless --session error-investigation app-tuesday.log
```

From the session menu, nless asks whether to use the session on what is open now or to open the file it was saved with. What does not fit the new file, such as a filter on a column it does not have, is named in a warning. The group of an [agent](#24-working-with-an-agent) is saved too, so an analysis it built once can be run on the next file. Its log is not.

**Rename a session:**

1. Press `S` — select the ✏️ option next to a session
2. Type the new name and press ++enter++

**Delete a session:**

1. Press `S` — select the 🗑 option next to a session
2. Confirm deletion — the session is removed

---

## 19. Views

While sessions save your entire workspace tied to a specific file, **views** save a single buffer's analysis settings as a reusable template. Views are portable — you can save a view while analyzing one dataset and apply it to a completely different file.

Using the `app.log` from the previous tutorials, or any data file:

```bash
nless app.log
```

**Save a view:**

1. Set up your analysis — filter to `ERROR` rows, sort by timestamp, hide some columns
2. Press `v` — the view menu opens
3. Select **💾 Save current view…** — a text prompt appears
4. Type `errors-only` and press ++enter++ — the view is saved to `~/.config/nless/views/errors-only.json`

**Load a view on different data:**

1. Open a completely different file: `nless other-app.log`
2. Press `v` — the view menu shows your saved views
3. Select **📌 Load errors-only** — the filter, sort, and column settings are applied to the new data
4. If some settings reference columns that don't exist in the new data, the notification tells you what was skipped (e.g. "2 skipped: sort (column 'response_time' not found), filter on 'status_code'")

**Undo a view:**

1. After loading a view, press `v` again
2. Select **↩️ Undo last view** — the buffer is restored to exactly how it was before the view was applied, including any rows that were filtered out

**Rename a view:**

1. Press `v` — select the ✏️ option next to a view
2. Type the new name and press ++enter++

**Delete a view:**

1. Press `v` — select the 🗑 option next to a view
2. Confirm deletion — the view is removed

!!! tip "Sessions vs. Views"
    **Sessions** (`S`) save your entire workspace (all buffer groups, cursor position, tab layout) and are tied to the data source — great for resuming work on a specific file. **Views** (`v`) save a single buffer's analysis settings and work across any data — great for reusable analysis patterns like "show only errors" or "pivot by status code".

---

## 20. Merging Multiple Streams

When investigating an issue across multiple log files, you can merge them into a single view ordered by arrival time with a `_source` column to identify where each row came from.

### CLI Merge

Create two sample files:

```
# app.log
timestamp,level,message
2024-01-15T10:00:01,INFO,User login
2024-01-15T10:00:03,ERROR,Database timeout
2024-01-15T10:00:05,INFO,Request completed
```

```
# worker.log
timestamp,level,message
2024-01-15T10:00:02,INFO,Job started
2024-01-15T10:00:04,WARN,Retry attempt 1
2024-01-15T10:00:06,INFO,Job completed
```

Merge them from the command line:

```bash
nless -m app.log worker.log
```

The merged view shows all rows interleaved by arrival time, with a `_source` column pinned on the left identifying which file each row came from. You can filter by `_source` to isolate one file's data (e.g. `f` on the `_source` column, then type `app.log`).

> **Delimiter conflicts:** If merged files use different delimiters (e.g. CSV + TSV), nless auto-switches to raw mode so all lines render cleanly with the `_source` column. Override with `--delimiter` if needed.

### Opening Multiple Files as Separate Groups

Without `-m`, passing multiple files opens each in its own buffer group:

```bash
nless app.log worker.log metrics.tsv
```

Switch between groups with `}` and `{`. Each group is independent — you can apply different filters, sorts, and columns to each.

### In-App Merge

You can also merge buffers that are already open:

1. Open two files as separate groups with `O`
2. Press `M` to open the merge picker
3. Select the buffer you want to merge with the current one
4. A new "merged" tab appears with combined data and the `_source` column

The `_source` column can be hidden/shown like any other column using `C` (column filter) or `h` (toggle hidden columns).

---

## 21. Ex Mode

Ex mode gives you a command-line prompt inside nless for quick operations without remembering keybindings. Press `:` to open the prompt.

Using `orders.csv` from earlier tutorials:

```bash
nless orders.csv
```

**Substitution — rewrite cell values:**

1. Press `c` and select `status` to jump to that column
2. Press `:` and type `s/shipped/delivered/` — all `shipped` values in the status column become `delivered`
3. Press `:` and type `s/pending/in-progress/g` — the `g` flag applies the substitution across all columns, not just the current one

**Filtering and sorting by name:**

1. Press `:` and type `filter customer alice` — a new buffer opens with only Alice's rows
2. Press `q` to close the filtered buffer
3. Press `:` and type `sort price` — sorts by the price column (cycles asc → desc → none)
4. Press `:` and type `sort price desc` — sorts descending directly
5. Press `:` and type `exclude status cancelled` — removes cancelled orders

**File operations:**

1. Press `:` and type `w filtered.csv` — writes the current buffer to `filtered.csv`
2. Press `:` and type `o other-data.csv` — opens a file in a new buffer group
3. Press `:` and type `q` — closes the current buffer (same as pressing `q`)

**Settings:**

1. Press `:` and type `set theme monokai` — switches to the monokai theme
2. Press `:` and type `set keymap emacs` — switches to emacs keybindings
3. Press `:` and type `delim ,` — changes the delimiter to comma

**The prompt helps as you type:**

The prompt suggests commands, and once a command is typed it suggests what the command takes.

1. Press `:` and type `so`. The list shows `sort — sort by column`
2. Go on to `sort ` with a space after it. The list is now the columns, from `sort order_id` to `sort status`
3. Go on to `sort price `. The list is `sort price asc — smallest first` and `sort price desc — largest first`
4. Clear the line and type `set `. The list is the settings there are, with what each one does. `limit ` lists sizes and what to do at the limit in the same way

A line above the list shows how the command is written and what the part you are typing is. After `:where price ` it reads:

```
where <condition>  a comparison: == != > >= < <= =~ !~; then && or || to add another
```

Press ++tab++ and ++shift+tab++ to go through the suggestions, and ++enter++ on a highlighted one to run it. ++esc++ puts the list away, and a second ++esc++ closes the prompt.

**Filter with a condition:**

`:filter` matches one column against a pattern. `:where` takes a condition over any of the columns, with numbers compared as numbers. Open the file again, so that the changes made above are out of the way:

```bash
nless orders.csv
```

1. Press `:` and type `where ` with a space after it. The list is the columns, and after them functions such as `contains(`
2. Type `price `. The list is the comparisons, with what each one means, from `== — is equal to` to `!~ — does not match the regular expression`
3. Type `> `. The list is the values in the `price` column: `14.99`, `24.99`, `9.99`. Type `10`
4. Type ` && status != `. The list is the values of `status`, in quotes because they are text. Type `'cancelled'`, or press ++tab++ to choose it
5. The line now reads `:where price > 10 && status != 'cancelled'`. Press ++enter++

A new buffer opens with the four orders that cost more than 10 and were not cancelled (1002, 1006, 1007 and 1009). The status bar shows `Filter: where price > 10 && status != 'cancelled'`.

**Add a column worked out from others:**

1. In the same buffer, type `:let total = quantity * price` and press ++enter++
2. A new buffer opens with a `total` column: `24.99`, `49.98`, `14.99` and `44.97`

The arithmetic is exact decimal arithmetic, so `0.1 + 0.2` is `0.3`. The new column sorts, filters, groups and adds up like any other.

**Mistakes are refused, not guessed at:**

Type `:where price > '10'` and press ++enter++. nless refuses it and leaves the prompt open for you to correct: quoted text is compared as text, where `9.99` comes after `10`, and that is almost never what a price comparison means. Take the quotes off and it runs.

The whole expression language, and how values are compared, is under [Expressions](keybindings.md#expressions).

**Jump around a long file, and mark your place:**

Make a file of 400 rows:

```bash
awk 'BEGIN { print "line,level,message"; for (i = 1; i <= 400; i++) print i "," (i % 23 ? "INFO" : "WARN") ",request " i " handled" }' > long.csv
nless long.csv
```

1. Type `:50%` and press ++enter++. The cursor is in the middle of the file, and the status bar shows `Row: 201/400`
2. Type `:mark a`. The row is marked as `a`
3. Type `:320`. The cursor is on row 320. Type `:mark b`
4. Press `'` and then `a`. The cursor is back on row 201
5. Press `'` twice. The cursor goes back to where it was before the jump, row 320
6. Type `:marks` to list the marks, `:delmark a` to delete one, and `:delmarks!` to delete them all

A mark is a letter from `a` to `z`, and belongs to the buffer it was set in: a filtered buffer opened from this one starts with none.

---

## 22. Checking Your Numbers

A total is only worth having when every row that should be in it is in it. nless can show where each line of the input went, which cells a sum left out and how a view was built, and it can write all of that down so that someone else gets the same answer from the same file.

Create a file called `payments.csv`. It has the kinds of mess a real export has: an amount with a thousands separator, two amounts that are not numbers, and a trailer line.

```csv
id,region,customer,amount,status
1,west,acme,120.50,paid
2,east,globex,80.00,paid
3,west,initech,"1,200.00",paid
4,east,acme,45.25,refunded
5,north,umbrella,n/a,paid
6,west,globex,300.00,paid
7,east,initech,99.90,paid
8,north,acme,60.10,paid
9,west,umbrella,0.10,paid
10,east,globex,0.20,paid
11,north,initech,$75,paid
12,west,acme,210.00,refunded
-- exported 2026-03-01 by billing --
```

```bash
nless payments.csv
```

### Where every line went

The file has 14 lines, and the status bar says `Row: 1/12` and `Skipped: 1`. Press `=`:

```
Row accounting
14 lines read from the input
  −1 header  → 13 left
  −1 not parsed into columns  → 12 left
      e.g. -- exported 2026-03-01 by billing --
✓ reconciles: view shows 12 rows
```

nless has counted again from the source lines and compared the result with what is on screen. Every line is in exactly one place: the header, a line that did not parse (the trailer, which it shows you), or a row of the view. Press `~` to open the lines that were left out as a buffer of their own.

### A total, and what it leaves out

1. Type `:exclude status refunded` and press ++enter++. A new buffer opens with the 10 payments that were not refunded
2. Press `c`, select `region`, and press `U`. There are 4 payments in `west`, 3 in `east` and 3 in `north`
3. Type `:agg sum(amount), avg(amount)` and press ++enter++:

    | count | region | sum(amount) | avg(amount) |
    |-------|--------|-------------|-------------|
    | 4     | west   | 1620.60     | 405.15      |
    | 3     | east   | 180.10      | 60.033333   |
    | 3     | north  | 60.10       | 60.1        |

    A notice comes with the buffer:

    ```
    Aggregates
    sum(amount), avg(amount): 2 cells are not numbers and are left out (in 1 group, e.g. 'n/a')
    Press = for the full row accounting.
    ```

    `1,200.00` is written as a number and is counted as one. `n/a` and `$75` are not, and nless does not guess at them: `north` has three payments, and its sum and its average are those of the one that is a number.

4. Press `=`:

    ```
    14 lines read from the input
      −1 header  → 13 left
      −1 not parsed into columns  → 12 left
          e.g. -- exported 2026-03-01 by billing --
      −2 filter status !~ /refunded/  → 10 left
      10 rows → 3 groups by region
      note: sum(amount), avg(amount): 2 cells are not numbers and are left out (in 1 group, e.g. 'n/a')
    ✓ reconciles: view shows 3 groups, counts sum to 10
    ```

The filter is a step of its own with the rows it took, the counts of the groups add up to the rows that reached them, and the cells left out of the sums are counted. **✓ reconciles** means the recount agrees with the screen. See [Row accounting](keybindings.md#row-accounting) for the other two answers it can give.

### How the view was built

Press `V`. A panel says how the view in front of you is made from its input:

```
Steps
  1. exclude status ~ /refunded/
  2. group by region
  3. aggregate sum(amount), avg(amount)
  4. sort by count ▼
```

Above the steps is the source (the file, its 14 lines and how they are split), and below them the columns that are not in the file, the row accounting, and whether the view can be written as a recipe. `j` and `k` scroll, `y` copies the panel as text, and `q` closes it. nless reads the panel off the view itself, so it is the same for a view you built with keys, with `:` commands or with the mouse.

### Write it down

Type `:recipe paid-by-region.recipe.json` and press ++enter++:

```
Wrote recipe to paid-by-region.recipe.json: 3 rows from 14 lines, checked against the input.
Rebuild it with: nless --replay paid-by-region.recipe.json
```

A recipe is a small JSON file that says how the view is made: the delimiter, the filters, the grouping, the aggregates and the sort. It holds none of your rows. It does record the line count and sha256 of the input, and of the table you were looking at.

### Replay it

Quit nless and rebuild the table from the recipe alone:

```bash
nless --replay paid-by-region.recipe.json
```

The table goes to stdout:

```
count,region,sum(amount),avg(amount)
4,west,1620.60,405.15
3,east,180.10,60.033333
3,north,60.10,60.1
```

and three checks go to stderr:

```
nless: replayed '3+a:sum(amount),avg(amount)' against /home/you/payments.csv
  ✓ input matches the recording: 14 lines, sha256 a5d7567cb32d…
  ✓ reconciles: view shows 3 groups, counts sum to 10
  ✓ result matches the recording: 3 rows, sha256 7e4443ae0b58…
```

The input is the file that was recorded, the rows add up, and the table is the one that was exported. Someone you send the recipe and the file to can run the same command and see the same three lines.

**Run it on next month's file:**

```bash
cp payments.csv payments-april.csv
echo '13,east,acme,500.00,paid' >> payments-april.csv
nless --replay paid-by-region.recipe.json payments-april.csv
```

```
  ⚠ input differs from the recording: 15 lines, sha256 … (recorded 14 lines, …)
  ✓ reconciles: view shows 3 groups, counts sum to 11
  · result differs from the recording, as the input does: 3 rows (recorded 3)
```

The table is written, with `east` now `4,east,680.10,170.025`, and replay says that it describes a different input. Had the input been the same and the result different, replay would have written no table and ended with an error.

Add `-o markdown` to get the table ready to paste into a pull request or a report, or `-o json` for another program. What a recipe can and cannot describe is listed under [Recipes](keybindings.md#recipes).

### Find the cells that are not numbers

To see what a sum would leave out before you take it, sort the column. Open the file again:

```bash
nless payments.csv
```

1. Press `c`, select `amount`, and press `s`. The numbers come first, in order from `0.10` to `1,200.00`, and after them the cells that are not numbers: `$75` and `n/a`
2. Press `a`. The summary of the column ends with `(2 non-numeric skipped)`

A column is read as numbers, dates or text, and sorted that way. See [How a column is ordered](keybindings.md#how-a-column-is-ordered) for what counts as a number.

---

## 23. Help, Settings and the Mouse

### Find a key

Press `?` for help. It has four tabs: **Keybindings**, **Ex Mode**, **Config** and **What's New**. `h` and `l` switch tabs, `j` and `k` scroll, and `q` closes help.

You do not have to know what nless calls a thing to find it:

1. Press `/` and type `cut`. Only three entries are left: `C` Show/hide columns, `X` Hide column and `d` Split column. None of them has "cut" in its name: an action is also found by what other tools call it
2. Press ++enter++. The cursor leaves the search box, the list stays as it is, and `j` and `k` scroll through what was found
3. Press `/` again and type `uniq`. The old search is selected, so what you type replaces it. The entry left is `U`, which marks a column as a key to group by
4. Press ++esc++ while you are in the search box to clear the search and see every key again
5. Press `l` to go to the **Ex Mode** tab. `/` searches the `:` commands in the same way
6. To check a key, type just that key. `b` in the search of the **Keybindings** tab shows `b` Left and nothing else, and `z` says `z is not bound in the vim keymap`. For a command, type it with its colon: `:sort`

The words can come in any order and form, so `columns splitting` finds `Split column`.

### Change a setting

1. In help, press `l` until you are on the **Config** tab. Its first line gives the path of your config file, and says that changes apply and are saved right away
2. The controls are, from the top: the theme, the keymap, `show_getting_started`, `status_format`, and a **Reset** button. `j` or ++tab++ goes to the next one, `k` or ++shift+tab++ to the one before
3. On the theme, press ++enter++. A list of the themes opens. Press ++down++ to move through it and ++enter++ to choose one: the colors change at once, and the choice is saved
4. Press `j` twice to reach `show_getting_started` and press ++enter++ to switch it
5. Press `j` to reach `status_format`. This one is a text box that holds the format of the status bar, all of it selected, so what you type replaces it. Type `{position} | {filter}` and press ++enter++: the status bar now shows only where the cursor is and the filter. Before you press ++enter++, ++esc++ puts the saved format back
6. Letters typed in the box are text, so leave it with ++tab++ or ++down++, not `j`. **Reset**, next to it, puts the default format back

The same settings can be typed at the `:` prompt (`:set theme dracula`, `:set keymap emacs`), and the [configuration page](configuration.md) describes the file itself.

### Use the mouse

Every action has a key, and the common ones can also be reached with the mouse. Open `orders.csv`:

```bash
nless orders.csv
```

1. Click the `price` header. The column is sorted (`▲`). Click it again to reverse the order (`▼`)
2. Right-click a cell that says `pending`. A menu opens: **Copy cell**, **Search cursor word**, **Filter by value**, **Exclude value**, **Add highlight**, **Sort column**. Each entry shows its key beside it
3. Click **Filter by value**. A buffer opens with the 3 pending orders
4. Click the first tab to go back to all the orders
5. Right-click the `status` header. This menu has the things done to a column: sort, pin, hide, move, split and pivot. Click **Pivot**
6. Double-click the `shipped` row of the pivot. A buffer opens with the 5 shipped orders, as it does when you press ++enter++ on the row

Right-click a tab to rename or close its buffer. The menu bar on the top line (**File**, **View**, **Data**, **Search**) holds the rest: **Data**, for instance, has the delimiter, column splits and their undo, JSON keys, the header line and time windows. ++esc++ closes a menu without choosing.

!!! tip "Showing someone else"
    `nless --demo file.csv` names each key on screen as you press it, and `#` shows a caption that you type. Both are meant for demos and recordings.

---

## 24. Working with an Agent

An AI agent such as Claude Code can work in the nless you are looking at. You ask a question in words; the agent reads the columns and filters of your session and opens the answer as a new tab in a group of its own, and a log keeps the steps it took. The tab is an ordinary buffer: you can check it, carry on from it, or close it.

### Connect

Start nless with `--listen`, here on `payments.csv` from [Checking Your Numbers](#22-checking-your-numbers):

```bash
nless --listen payments.csv
```

A notice says where it is listening, a socket such as `/run/user/1000/nless/12345.sock`.

Then tell your agent about the bridge, once. For Claude Code:

```bash
claude mcp add nless -- nless-mcp
```

`nless-mcp` is installed along with nless.

### Ask

In the agent, ask about the data in words: *"In my nless session, what did each region pay? Leave out the refunds."*

In nless, a new buffer group opens, named after the agent, and the answer comes to the front in it. The group's tabs are `log` and the views the agent makes, which are marked with `✦`:

```
 1 log  2 ✦ paid by region
```

`{` and `}` go between your group and the agent's.

What the agent names the tab and how it builds the view will vary with how you ask.

### See what it did

The agent works without notices. Press `o` to open its log, which has a row for every request it made. The row of the view above has the steps under `detail` and the row accounting under `result`:

```
filter status ~ /paid/; group by region; aggregate sum(amount); sort by count ▼
3 rows; ✓ reconciles: view shows 3 groups, counts sum to 10
```

The log is an ordinary buffer: `/` searches it, `f` filters it and `W` writes it to a file. Press `o` again to go back to where you were.

### Check its work

An agent's view is checked the way your own are:

- `=` shows where every line went, and the cells its sums left out
- `V` shows how the view was built. It is the same panel as for a view built by hand, read off the view and not off what the agent says it did
- `:recipe` writes the view as a file that `nless --replay` rebuilds and checks

The agent is given the same accounting with every view it reads, so it can tell you when the numbers do not add up.

### Ask to be shown

Ask *"show me an example of a paid order"*. Your cursor goes to the row, the row is colored, and a line above the status bar says what to see there. Press `''` to go back to where you were. When the agent marked several rows, `.` goes from one to the next, and `:delmarks!` removes the marks.

### What an agent can reach

The agent talks to nless over a Unix socket that only your user can open. Nothing listens on the network. It can read the session you started with `--listen`, open tabs in it, highlight and mark rows, move your cursor to show you one, change the delimiter of a tab when you ask, and close the tabs it made; it cannot close yours. The tools and their limits are described in [Agent Control](agents.md).

---

## 25. Putting It All Together

This tutorial ties together regex parsing, filtering, pivoting, row accounting, excluded lines, and export into a single investigation workflow. Create a file called `app.log`:

```
2025-03-01 08:00:01 INFO  server started on port 8080
2025-03-01 08:00:15 INFO  GET /api/health 200 user=system ip=10.0.0.1
2025-03-01 08:01:22 WARN  GET /api/users 429 user=alice ip=10.0.0.50
2025-03-01 08:01:45 ERROR POST /api/orders 500 user=bob ip=10.0.0.51
2025-03-01 08:02:10 INFO  GET /api/users/1 200 user=alice ip=10.0.0.50
2025-03-01 08:02:33 ERROR GET /api/orders/99 500 user=carol ip=10.0.0.52
2025-03-01 08:03:01 WARN  POST /api/users 400 user=dave ip=10.0.0.53
2025-03-01 08:03:15 INFO  GET /api/health 200 user=system ip=10.0.0.1
2025-03-01 08:04:00 ERROR DELETE /api/users/5 403 user=eve ip=10.0.0.54
2025-03-01 08:04:22 INFO  PUT /api/users/1 200 user=alice ip=10.0.0.50
2025-03-01 08:05:10 ERROR POST /api/orders 500 user=bob ip=10.0.0.51
2025-03-01 08:05:45 INFO  GET /api/orders 200 user=frank ip=10.0.0.55
```

**Step 1 — Parse with regex capture groups:**

```bash
nless app.log
```

Press `D` and enter:

```
(?P<date>\d{4}-\d{2}-\d{2}) (?P<time>\S+) (?P<level>\w+)\s+(?P<method>\w+) (?P<path>\S+) (?P<status>\d+) user=(?P<user>\w+) ip=(?P<ip>\S+)
```

nless then asks for a name to save the regex under as a format. Press ++esc++ to skip that here.

**Step 2 — Investigate errors:**

1. Press `c` and select `level`, then press `f`, type `ERROR`, press ++enter++
2. You see only error lines with structured columns

**Step 3 — Find repeat offenders:**

1. Press `c` and select `user`, then press `U` to group by user
2. Press `=` to check the count before you rely on it:

    ```
    12 lines read from the input
      −1 not parsed into columns  → 11 left
          e.g. 2025-03-01 08:00:01 INFO  server started on port 8080
      −7 filter level =~ /ERROR/  → 4 left
      4 rows → 3 groups by user
    ✓ reconciles: view shows 3 groups, counts sum to 4
    ```

    All 12 lines are accounted for: one did not match the regex, seven were not errors, and the four that are left are the ones counted.

3. Bob appears twice — press ++enter++ on his row to see his specific errors

**Step 4 — Check excluded lines:**

1. Press `q` to go back to the original regex-parsed buffer
2. Press `~` to see lines that were excluded — this includes both lines that didn't match the regex pattern *and* lines removed by filters
3. The `server started` line appears here (it has no method/path/status/user/ip)
4. Press `~` again from this buffer to chain further — each `~` accumulates exclusions from all ancestor buffers, letting you drill into what's being filtered out at every level

**Step 5 — Export findings:**

1. Navigate back to the error-filtered buffer (press `L` / `H` to switch buffers)
2. Press `W`, type `errors.csv`, press ++enter++

