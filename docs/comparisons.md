# How nless compares

These summaries cover what sets nless apart from each tool, and when the other tool is the better choice. The [feature table](https://github.com/mpryor/nothing-less#alternatives) has the side-by-side view.

Last checked in December 2026 against lnav 0.14.1 and the 0.15.0 beta, VisiData 3.5.1, csvlens 0.15.1 and Toolong 1.4.0. [Corrections are welcome](https://github.com/mpryor/nothing-less/issues).

| Tool | In one line |
|---|---|
| [lnav](#lnav) | lnav puts log messages on a timeline. nless turns any text into a table. |
| [VisiData](#visidata) | VisiData is a workbench for data at rest. nless is a pager for data that is still arriving. |
| [csvlens](#csvlens) | csvlens views a CSV file. nless also groups, aggregates and reads other formats. |
| [Toolong](#toolong) | Toolong reads and tails log lines. nless splits them into columns you can query. |

## lnav

[lnav](https://lnav.org) recognizes log formats, merges files by time, and lets you query the messages with SQL.

**What nless does differently**

- **Columns without a format definition.** nless infers columns from `kubectl get pods`, a CSV or a semicolon-separated export. In lnav, a file with no matching format opens as plain text. The 0.15.0 beta adds CSV and TSV support, but apart from metrics CSVs that start with a timestamp column, you declare the columns in a format first.
- **Keys instead of SQL.** Sort the current column with `s`, group by it with `U`, and open a group with `enter`. In lnav, sorting and grouping by a field are done in SQL.
- **Results that stay live.** A grouped or sorted view in nless updates as lines arrive. An lnav query result is a snapshot that you re-run with `F5`.

**Choose lnav when** you want SQL, a timeline across many log files, or its much larger set of built-in log formats.

## VisiData

[VisiData](https://www.visidata.org/) opens dozens of file formats and databases, and can edit, join, plot and script them with Python.

**What nless does differently**

- **Grouping that follows the stream.** With `kubectl get events -w | nless`, groups and their counts update as rows arrive. A VisiData frequency table is built from the rows loaded so far and has to be reloaded to include new ones.
- **Built for endless input.** nless has tail mode, arrival times, rolling time windows, and limits by lines or memory for streams that never finish.
- **More inferred from plain text.** nless detects semicolon, pipe and space-aligned columns, and 22 common log formats. VisiData reads comma and tab files directly, but needs to be told about the others, for example with `-f fixed`.
- **Accounting for every line.** `=` recounts a view from its source lines and shows which were not parsed, filtered out or grouped.

**Choose VisiData when** you need to edit data, join tables, draw plots, use Python expressions, or open Excel, Parquet or a database.

## csvlens

[csvlens](https://github.com/YS-L/csvlens) is a focused CSV viewer: `less`, but with columns.

**What nless does differently**

- **Analysis as well as viewing.** nless groups rows, adds sums and averages per group, counts by time bucket, and computes new columns. csvlens searches, filters and sorts.
- **Filters that build up.** Each nless filter narrows the last one and opens in its own tab, so you can step back. In csvlens, a new row filter replaces the previous one.
- **More than delimited files.** nless also reads JSON, logs, space-aligned output and anything a regex can split. csvlens reads files with a single-character delimiter.
- **Several inputs.** nless opens or merges multiple files. csvlens opens one.

**Choose csvlens when** you only need to look through a CSV, want a cell picker for a shell script, need Windows support, or want to embed a viewer in a Rust program.

## Toolong

[Toolong](https://github.com/Textualize/toolong) views, tails, merges and searches log files, with syntax highlighting and pretty-printed JSON lines.

**What nless does differently**

- **Log lines become columns.** nless splits known log formats, JSON and your own regexes into fields. Toolong highlights the line but keeps it as text.
- **Questions, not only search.** nless can filter to the 500s, group them by path and sort by count. Toolong finds and highlights matching lines.
- **A pipeline stage.** nless can write its results as CSV, JSON Lines, Markdown and more, with or without the UI.

**Choose Toolong when** you want to read or tail logs as they are, open compressed logs directly, or work on Windows.
