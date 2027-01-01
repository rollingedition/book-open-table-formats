---
chapter_id: snapshots-and-time-travel
---

# Read a table as it was at an earlier snapshot

This chapter teaches you to read a table as it was after an earlier commit, in each of the three formats: list its commits, read one by the number its format uses, and compare those numbers across formats without mixing them up.

Suppose a dashboard total for `wiki.pageviews_hourly`, which sums `views` by hour, moves after the third hour lands, and its owner asks two questions. What was the total before that commit? And did the table change, or only the query? Answering them takes the table's history, and a way to read an old state of the table. The table has five columns: `hour_utc`, `domain_code`, `page_title`, `views` and `response_bytes`. Each example in this chapter builds its own copy of the table, as [chapter 1](#land-three-hours) does: it creates the table and appends hours 00, 01 and 02 as three commits. Hour 00 has {{out:snapshot-history:snapshot 1 rows added}} rows, and each of the other two hours has {{out:snapshot-history:snapshot 2 rows added}}.

## Every data commit leaves a snapshot {#every-commit-is-a-snapshot}

[Chapter 1](#append-each-hour) lands the three hours as three commits. Each of those [commits](#what-a-table-format-adds) adds data and leaves a [snapshot](#files-metadata-and-commit), which is what you read later.

A commit changes the table's metadata in one atomic step, so a reader sees the table either before the commit or after it, never in between. In Apache Iceberg, each data commit, such as these appends, leaves a snapshot; a schema-only change need not, as [chapter 3](#add-response-bytes) shows. The [Iceberg spec](https://iceberg.apache.org/spec/) defines a snapshot as "the state of a table at some time", used to access the complete set of data files in the table, and it describes each change as an atomic swap of metadata files.

A snapshot has a unique ID, a creation time, and a summary. In Apache Iceberg, the operation is the field in a snapshot's summary that says what kind of change made the snapshot: [`append`](#files-metadata-and-commit), `replace`, `overwrite` or `delete`. A program that reads the table's history can use it to skip the snapshots it has no use for. The spec requires the field in every summary. An `append` added data files and removed none. A later data commit adds a snapshot and leaves the earlier ones alone, which is what lets the dashboard owner ask about a state that is no longer the newest.

Before any scan, read the history: the example lists the three commits in order, each with its operation and the rows it added, first for Iceberg and then for Delta Lake.

[Example: snapshot-history](../examples/snapshot-history.py)

All three commits used `append`, so none of them rewrote or removed a file. Hour 00 added {{out:snapshot-history:snapshot 1 rows added}} rows, one fewer than the others because the data cut dropped one row from it, as the [data README](../examples/data/README.md) explains. Hours 01 and 02 each added {{out:snapshot-history:snapshot 2 rows added}}. The history names the table's three states, and the owner's question starts there.

pyiceberg gives each snapshot a long integer ID, which the output never prints: `snapshot_labels` maps the IDs, in commit order, to the labels "snapshot 1", "snapshot 2" and "snapshot 3".

The same three hours went to a Delta Lake table through `write_deltalake`, one write per hour, and each write made a version. A version, in Delta Lake, is the state of a table after one commit, numbered from 0 upwards. Each commit makes a new one, and you can query an earlier one by its number as long as its files are kept. The first write is therefore version 0. Delta's history lists the operation and the rows written for each version, and the example sorts it by version and prints Delta's own numbers. Each Delta write is a `WRITE` operation that adds the same rows as the matching Iceberg snapshot: {{out:snapshot-history:version 0 rows added}} rows for version 0, then {{out:snapshot-history:version 1 rows added}} and {{out:snapshot-history:version 2 rows added}}.

The history answers the first half of the owner's question. It says which commit changed the table and how many rows that commit added. An `append` adds files and removes none, so it cannot have removed rows, but late or repeated rows can raise an hour's total: in [chapter 1](#first-table-production-failures), a second append of hour 00 takes the table from {{out:append-hours:rows in table}} rows to {{out:append-hours:rows in table after the repeat}}. Read the affected rows before you blame an operation. The history does not say what a query did; the reads in [the next section](#read-an-earlier-snapshot) answer that.

**Working rule:** Before you read or change a table, list its history in the format you use, and use that list as the only source of commit numbers. Sort the list by commit order, label Iceberg snapshots with `snapshot_labels` before you print them, and print Delta versions as Delta numbers them. Read the operation with each commit. An `append` removes no rows, but it can raise an earlier hour's total. When a total moves, read the affected rows before you blame an operation.

### What a snapshot points to {#what-a-snapshot-points-to}

A snapshot holds no rows. It points to the files that hold them. In format versions 2 and 3, a snapshot records a manifest list, and that is where its files are found. The definition in the [previous section](#every-commit-is-a-snapshot) makes the snapshot the way in to the complete set of data files, so a reader starts from the snapshot and follows it to the files.

That makes a snapshot a set of pointers, and the consequence matters for every section that follows. A snapshot reads only while the files it names still exist. Time travel is therefore not a backup. It reads only the files the table still keeps, and the table keeps a file only while some snapshot names it. [Chapter 7](#snapshots-keep-files-alive) removes the old snapshots and the files only they named, which ends the time travel to those states.

The commit's operation shows what sharing is possible. The spec defines [`append`](#files-metadata-and-commit) as the operation where "only data files were added and no files were removed." So snapshot 3 names the files of hour 00 again, because the third commit did not rewrite them. Several snapshots can name the same file, and a commit costs only the files it wrote plus the pointers to them.

The row counts in [Snapshots in pyiceberg](#snapshots-in-pyiceberg) show the pointers at work. Snapshot 2 reads back {{out:read-as-of-snapshot:snapshot 2 rows}} rows, which is the {{out:snapshot-history:snapshot 1 rows added}} rows of hour 00 plus the {{out:snapshot-history:snapshot 2 rows added}} of hour 01, and nothing from hour 02. Snapshot 3 reads all three hours. Each snapshot reads the rows that its commits had made visible by then, and no more. The gap between the two counts is the rows that the third commit added, {{out:snapshot-history:snapshot 3 rows added}} of them, so the history and the reads agree.

**Working rule:** Treat an old snapshot as readable only while its files exist. Before you remove files, decide which snapshots you keep, and expire the others first; in Delta Lake, lengthen [vacuum's retention](#vacuum-in-delta-lake) instead. A query over an old snapshot that fails after a cleanup is a missing file. The fix is to find that file in a copy of the table, not to read a different snapshot in its place.

## Read an earlier snapshot {#read-an-earlier-snapshot}

Reading an earlier snapshot means naming it when you scan the table. Each format has its own way to name one. Iceberg takes a snapshot ID. DuckLake takes a snapshot number in `AT (VERSION => n)`. Delta Lake takes a version number. The three numbers do not count the same things.

The owner's first question is what the total was before the third hour landed. The answer is the state after the second commit, snapshot 2.

### Snapshots in pyiceberg {#snapshots-in-pyiceberg}

In pyiceberg {{version:pyiceberg}}, `scan(snapshot_id=...)` reads the table as of that snapshot, and a scan with no snapshot ID reads the current snapshot. Two scans by ID answer the owner's first question from the table's own history, and the example also reads the current table and compares it with snapshot 3.

[Example: read-as-of-snapshot](../examples/read-as-of-snapshot.py)

Snapshot 2 answers the owner's first question. Before the third commit, the table held {{out:read-as-of-snapshot:snapshot 2 views}} views in total, and snapshot 3, after it, holds {{out:read-as-of-snapshot:snapshot 3 views}}. Reading the table with no ID gives the same rows as snapshot 3, and the check compares the rows themselves, not only their count.

The views column answers the owner's second question. Snapshot 3 has more views than snapshot 2, and the difference is the views that hour 02 added. The total changed because the third commit added rows, not because the dashboard's query changed. Two reads of the same table show that without any change to the query.

A reader who has the label "snapshot 2" in mind might pass the number 2 as the ID. That call fails, and the failure is the safe outcome:

`{{out:read-as-of-snapshot:read by label}}`

The error names the number it was given, which is not a snapshot ID, and nothing in the table changed. The reader then knows to look the ID up. The example itself looks each ID up in `table.snapshots()` and never computes one from a count. The labels exist for the prose, and the IDs for the scan.

**Working rule:** Get snapshot IDs from `table.snapshots()` and pass the ID you looked up, never a label's number. Map the IDs to labels in commit order before you print anything. When the question is the state after a commit, find that commit in the history first, and read the snapshot it created.

### Read a commit by its number in each format {#versions-in-ducklake-and-delta}

Delta Lake reads an earlier [version](#every-commit-is-a-snapshot) with `DeltaTable(path, version=n)`. The version is the commit's position in the table's history, counted from 0, so version 0 is the first write. The helper `read_delta` takes the path and an optional version and returns the rows as a sorted Arrow table. In this book, every Delta read goes through deltalake's `QueryBuilder`, which the helper calls for you. The [decisions section](#snapshot-decisions) gives the reason.

A DuckLake snapshot is the numbered state of everything in a DuckLake catalog, its schemas, tables and data, after one commit. Unlike an Iceberg snapshot, which covers one table, it lets you query the whole catalog as it was then. Creating a schema or a table is a commit too, and DuckLake numbers its snapshots from 0 as well, so the first insert in a new catalog is not number 1. The [DuckLake time travel page](https://ducklake.select/docs/stable/duckdb/usage/time_travel) shows the clause for reading one, `SELECT * FROM tbl AT (VERSION => 3);`, and says the snapshot to query can be specified by timestamp or "explicitly using a snapshot identifier". The book uses the identifier. You read the number from `ducklake_snapshots`, not from your own count of inserts.

The three-version example makes the numbers diverge while the row counts agree: it writes the same three hours to a Delta table and a DuckLake table, one commit per hour in each format. It reads each commit back by its number, prints both row counts, counts the DuckLake snapshots before the first insert, and shows one failure.

[Example: three-version-numbers](../examples/three-version-numbers.py)

The first insert is "snapshot 4", not "snapshot 1", because the DuckLake catalog already holds {{out:three-version-numbers:snapshots before the first insert}} snapshots before it: the default schema that DuckLake creates on attach, the `wiki` schema and the table. This book labels DuckLake's snapshots from 1, setup included, so "snapshot 4" is DuckLake's own number 3 plus one. A reader who counts inserts from 1 gets the wrong label.

After each hour the two formats hold the same number of rows, even though they number their commits differently. The hour is the key that lines them up, because the formats do not share a numbering. After hour 02, which is the full table, Delta version 2 has {{out:three-version-numbers:after hour 02, Delta version 2 rows}} rows and DuckLake snapshot 6 has {{out:three-version-numbers:after hour 02, DuckLake snapshot 6 rows}}, and the earlier hours match in the same way.

The table below sets the three numbers side by side.

| Format | Number that names a commit | Which changes it counts | How you read it |
| --- | --- | --- | --- |
| Iceberg | Snapshot ID, a long integer | Each commit that changes data | `scan(snapshot_id=...)` |
| Delta Lake | Version, counted from 0 | Each commit to the table | `DeltaTable(path, version=n)` |
| DuckLake | Snapshot number, counted from 0 (the book's label is one higher) | Every change to the catalog, including schema and table creation | `AT (VERSION => n)` |

**Working rule:** Compare formats by the hour each commit loaded, never by raw number. Print Iceberg and DuckLake snapshots with their labels, print Delta versions as Delta numbers them, and bind the counts to them. Read Delta only through `read_delta`, and read DuckLake only with numbers that come from `ducklake_snapshots`. If a table in one format gets commits that the other does not, the labels stop lining up, and the history of each format becomes the only reliable record.

## What goes wrong in production {#snapshot-production-failures}

The failures in this chapter are the ones a reader is likely to meet first. The first two appear in this chapter's examples. The third and fourth are argued from the documentation and the book's rules, and the fifth and sixth lean on [chapter 1](#what-a-table-format-adds) and [chapter 7](#snapshots-keep-files-alive). The first is the number that is not an ID. A failed scan is a safe failure, because the error says what was wrong. Worse failures come from reading a number that is valid in one format and means something else in another, or from a query that runs and returns something unexpected. The [read-as-of-snapshot example](#snapshots-in-pyiceberg) shows the first kind: the ID guess fails loudly, and the error text names the value that was passed.

A time column fails differently: what you get back depends on DuckDB's Python client, not on the catalog. The three-version example selects `snapshot_time` from `ducklake_snapshots` and prints the type of the first value:

`{{out:three-version-numbers:snapshot time type}}`

At the pinned DuckDB, the client turns a `TIMESTAMPTZ` column such as `snapshot_time` into a `datetime` whose time zone is a `ZoneInfo`, from Python's standard library. The [duckdb-python release notes](https://github.com/duckdb/duckdb-python/releases/tag/v2.0.1) record the switch from pytz to `zoneinfo` (duckdb-python#710). At the book's previous pin the client needed pytz for the same conversion, and the fetch failed, because the pins don't install it. Code that fetches a time column depends on how the client converts it, so check the type it receives after every DuckDB update.

Reading by timestamp is the third trap. DuckLake accepts a timestamp in `AT (TIMESTAMP => ...)`, and Iceberg snapshots have a creation time. A timestamp picks a state by the clock, and the clock is the time when each commit ran. In production that is a good way to ask for "the table as it was at nine in the morning". An example would have to take a clock time from the run, which changes on every run, so the book uses IDs and version numbers instead. Choose the timestamp form when you need a point in wall-clock time and you have a record of when each commit ran. Choose the number form when you need the same answer every time.

Numbers drift between formats. Two formats can hold the same table, and the same label can then name different states. The book's example commits the same hours in the same order, so the labels agree. A production table that receives a repair in one format and not the other will not agree. Even with identical histories, the raw numbers do not line up across formats, because DuckLake's snapshot numbers also count schema and table creation. A dashboard that reads "version 4" from both formats will show different totals, so compare commits by their labels. The check is to compare the row counts for the label in both formats before you trust either number. The three-version example does that.

A file count can also read low, because DuckLake may keep a small insert in the catalog instead of writing a Parquet file, under the default [chapter 1](#what-a-table-format-adds) names. The example's first hourly batch alone holds {{out:three-version-numbers:after hour 00, DuckLake snapshot 4 rows}} rows, far over that limit, so under that default each of its inserts is written as a file. A count of data files is only meaningful once you know the row limit.

The failure this chapter warns about most comes later, at a read after a cleanup. [What a snapshot points to](#what-a-snapshot-points-to) gives the reason: the error appears only when a reader asks for a snapshot whose files are gone. Nothing fails at the cleanup itself. [Chapter 7](#snapshots-keep-files-alive) shows which files a cleanup removes.

**Working rule:** Read the error text before you change the query. It names the value, the module or the version that failed, and that is the fastest route to the fix. Compare each count in one format with the same label in the other format before you trust either one. Keep the snapshot your question needs readable until the question is answered, and expire only the snapshots that no question still needs. Record the label and the format's name with every number you report, so that a reader of the report can reproduce it.

## Decisions this chapter made {#snapshot-decisions}

- **Labels, not IDs.** The printed lines carry labels such as "snapshot 2" for Iceberg and DuckLake, counted from 1 over every snapshot the format records. For DuckLake that includes the three setup snapshots, so DuckLake's own number is one less. The Iceberg IDs and the DuckLake snapshot numbers never reach the output. Delta prints its version numbers, which count from 0 and are the numbers a reader passes to `DeltaTable`. A reader can rerun an example and compare its text line by line, and a diff shows a change in the data or the library, never a change in a random ID. The labels are mapped in commit order, so they keep their meaning when a library returns its history in another order.
- **IDs and version numbers, not timestamps.** A timestamp read depends on the clock and on when each commit ran. We read by ID or number, so that a reader gets the same rows from the same commit whenever the example runs. A production reader who needs wall-clock time should use the timestamp form and keep a record of when each commit ran.
- **Delta reads through `read_delta` only.** The helper reads through deltalake's `QueryBuilder`. At these pins, the `to_pyarrow_table()` path aborts at exit in some runs, as [chapter 8](#catalog-decisions) measures. We fix the read path rather than work around the abort, so no example calls `os._exit` or hides the exit status.
- **DuckLake through the helpers only.** Every DuckLake run loads DuckLake with `connect_ducklake` and attaches it with `attach_ducklake`. We never set `allow_unsigned_extensions`. The book's runs load DuckDB's official, signed DuckLake extension from the vendored file in the repository, after the helper checks both hashes against `SOURCE.toml`, so an offline run needs no download. Only on a reader's own machine, when that vendored file is absent, does `connect_ducklake` run `INSTALL ducklake`.
- **Narrow queries on the catalog.** Queries on `ducklake_snapshots` name their columns, and the reads by number leave out `snapshot_time`, because its value changes with every run. Only the type of a time value is printed, never the time itself.
- **Delta keeps its own numbers.** Delta prints its real version, counted from 0. Each label says only which commit it is in its own table, and never that two formats hold the same state. Comparing the row counts for each label is what checks that.
- **Failures printed, not raised.** Two examples end with a call that fails on purpose, and each one catches the error and prints it. The failure is shown because a reader will meet it, and the error text is printed in full so the reader can match it against their own output.
- **Read the history before the state.** The code lists each format's commits, and only then reads a commit by its number. A chapter reader gets the operation and the row count for each commit before any scan, so a count that looks wrong can be checked against the commit that produced it.
