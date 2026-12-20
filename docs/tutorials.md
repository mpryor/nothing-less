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

## 6. Splitting Columns with Regex Capture Groups

Column delimiters (`d`) also support regex capture groups — useful for breaking apart a single column into structured sub-columns.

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
3. Each query parameter is split into its own column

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

## 10. Reshaping Data with Column Visibility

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

## 11. Exporting Results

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
| anything else | CSV (default) |

So `shipped-orders.json` would write JSON Lines, `shipped-orders.tsv` would write tab-separated, etc.

**Copy a single cell:**

Move the cursor to any cell and press `y` to copy its contents to the clipboard.

**Write to stdout:**

Press `W` and type `-` to write to stdout and exit — useful for piping nless output to other tools:

```bash
nless data.csv  # filter/sort interactively, then W and -
```

---

## 12. Live Debugging a Web Server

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

## 13. Time Windows and Arrival Timestamps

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

## 14. Auto-Detecting Log Formats

nless detects common log formats when it opens your data, and applies the right regex delimiter. Press `P` to choose another. This saves you from manually writing regex patterns for well-known formats like syslog, Apache access logs, Spring Boot, and more.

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

Press `P` to see every way nless can split the lines: the delimiters, your saved formats and the built-in ones, in one list sorted by confidence.

The confidence comes from a sample of lines from across the data. It is the share of lines that fit, lowered when the match could be an accident. For example, a delimiter scores higher when there is a header row, and a format nless made up from the data scores lower than a built-in one. Of two saved formats that both match, the one with more columns scores higher.

As you move through the list with ++up++ and ++down++, the table shows the first 200 lines the way the highlighted one would split them. Nothing changes until you press ++enter++, which applies it and clears the filters and sort; ++escape++ goes back to the view you had. Scroll the preview with ++left++ and ++right++, ++page-up++ and ++page-down++, or the mouse.

### Logs behind a prefix

Container tools put something in front of each line, such as the pod and container. `P` lists these prefixes too, alone and together with each saved or built-in format that matches the rest of the line:

```
 93%  stern + HAProxy HTTP (pod, container, host, client_ip, client_port +19)
 85%  stern (pod, container, message)
```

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
2. After the delimiter is applied, nless prompts: "Enter name to save format or press <ESC> to skip"
3. Type a name (e.g. "My App Log") and press ++enter++

When nless has guessed a format (**Auto-detected**), you can save it without writing a regex:

1. Press `P` and choose **Auto-detected**, also when it is the one in use
2. Type a name for the format and press ++enter++, or press ++escape++ to leave it unsaved
3. nless goes through the columns one by one, with a sample value of each. Type a new name, or press ++enter++ to keep the one it made up. ++escape++ keeps the rest as they are

The format is saved after the last column. Renaming a column clears the filters and sort. Names can hold letters, digits and underscores; spaces become underscores.

The format is saved to `~/.config/nless/log_formats.json` and will be checked first (with higher priority) the next time you open matching data. See [Custom Log Formats](configuration.md#custom-log-formats) for details on editing the file directly.

---

## 15. Pipe Workflows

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

---

## 16. Multiple Regex Highlights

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

## 17. Sessions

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

**Rename a session:**

1. Press `S` — select the ✏️ option next to a session
2. Type the new name and press ++enter++

**Delete a session:**

1. Press `S` — select the 🗑 option next to a session
2. Confirm deletion — the session is removed

---

## 18. Views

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

## 19. Merging Multiple Streams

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

## 20. Ex Mode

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

**Autocomplete:**

Ex mode supports autocomplete — start typing a command and press ++tab++ to see suggestions. Column names, theme names, and keymap names are all suggested contextually.

---

## 21. Putting It All Together

This tutorial ties together regex parsing, filtering, pivoting, excluded lines, and export into a single investigation workflow. Create a file called `app.log`:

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

**Step 2 — Investigate errors:**

1. Press `c` and select `level`, then press `f`, type `ERROR`, press ++enter++
2. You see only error lines with structured columns

**Step 3 — Find repeat offenders:**

1. Press `c` and select `user`, then press `U` to group by user
2. Bob appears twice — press ++enter++ on his row to see his specific errors

**Step 4 — Check excluded lines:**

1. Press `q` to go back to the original regex-parsed buffer
2. Press `~` to see lines that were excluded — this includes both lines that didn't match the regex pattern *and* lines removed by filters
3. The `server started` line appears here (it has no method/path/status/user/ip)
4. Press `~` again from this buffer to chain further — each `~` accumulates exclusions from all ancestor buffers, letting you drill into what's being filtered out at every level

**Step 5 — Export findings:**

1. Navigate back to the error-filtered buffer (press `L` / `H` to switch buffers)
2. Press `W`, type `errors.csv`, press ++enter++

