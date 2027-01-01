---
chapter_id: first-table
---

# Build a first table, end to end

By the end of this chapter you can commit batches of rows to a table, read the table back in DuckDB, and check the totals. This book is for data and analytics engineers who write SQL and Python and have to decide how their lakehouse tables are stored, changed, cleaned up, shared and moved between formats. It builds one result: a pageviews table that you store, change, read as of an earlier snapshot, clean up, register in a catalog and move between formats.

Six hours of Wikimedia pageviews, sitting in a folder, are not yet a table. The folder does not say which of its files belong to the table, and a load that stops halfway leaves a file that looks like every other. The table this book builds is hourly: each row says how many times one public Wikipedia article was viewed in one hour, in one language edition. We call it the pageviews table.

This chapter builds a rough version of that table. It writes the table in three formats (Apache Iceberg, Delta Lake and DuckLake) and reads each back into DuckDB, so you can compare the totals. Each later chapter makes one step solid:

- Chapter 2 reads the table as it was at an earlier snapshot.
- Chapter 3 adds and renames columns without rewriting files.
- Chapter 4 changes the partitioning without rewriting old files.
- Chapter 5 corrects rows with deletes, updates and merges.
- Chapter 6 compacts the small files that hourly appends leave.
- Chapter 7 expires snapshots and removes files that no snapshot reaches.
- Chapter 8 registers tables in a catalog and queries them from DuckDB.
- Chapter 9 moves a table between formats and checks the copy.
- Chapter 10 chooses a format from what your tools support.

You know SQL, Python and Parquet, and you know what a partition is. This chapter does not explain them.

The pageviews table's rows cover six hours of 3 June 2024, from 00:00 to 05:59 UTC. They come from the [Wikimedia pageviews dumps](https://dumps.wikimedia.org/other/pageviews/2024/2024-06/), which the Wikimedia project releases under CC0. The book keeps the 500 most-viewed titles in each hour, across the English, German, French and Japanese editions, after special pages are removed. The day is fixed and in the past, so the dumps for it will not change, and the data in the repository will not go stale. [The data folder's README](../examples/data/README.md) gives the source, the licence and the exact cut.

The data is messy on purpose. Titles carry underscores and non-Latin scripts, and the counts are skewed: the top title in hour 00 has far more views than the title at position 500. Every row in the cut has a `response_bytes` of 0, as the [data folder's README](../examples/data/README.md) records. The book keeps the column as the cut gives it, so it is 0 throughout. These values stay in the data, because a table format has to store them as they are.

## What a table format adds to files {#what-a-table-format-adds}

Anything that reads the folder sees every file in it. A table format answers that with metadata. Metadata, in an open table format, is the record, kept apart from the rows, of a table's schema and of which data files made up the table at each point in its history. Query engines read it to find the files they need. The table moves from one state to the next only through a commit. A commit, in a table format such as Apache Iceberg, is a single all-or-nothing change to a table. It writes new metadata in one step, so readers see the table before the change or after it, never halfway. A load that stops before that step leaves files that the metadata never lists, so a reader of the table never sees them.

Each table format has its own metadata and its own words for these ideas. Iceberg calls the state after a commit a [snapshot](#files-metadata-and-commit). Delta Lake numbers its [versions](#every-commit-is-a-snapshot). DuckLake records its snapshots in a [catalog file](#create-catalog-and-table). This chapter writes all three, so you can see the same rows in each.

Where the metadata sits differs too. Iceberg keeps it in layers of files. A metadata file, in Apache Iceberg, is the file that describes a whole table: its columns, its [partitioning](#partition-specs-are-versioned) and its snapshots, the saved states that can be read. Every change to the table writes a new one, and the table's catalog points to the current one. The metadata file also names the current snapshot, which is where a reader starts.

Two more layers lead from a snapshot to the data. A manifest list, in Apache Iceberg, is the file that describes one snapshot, a saved state of a table. It names the manifests, the files that in turn list the data and delete files, and summarizes each one so that a query can skip those it doesn't need. A manifest is a file in an Apache Iceberg table that lists some of the table's data or [delete files](#delete-rows-iceberg-and-delta), with column statistics for each. A query engine reads it to skip files that can't hold matching rows. The [Iceberg spec](https://iceberg.apache.org/spec/) defines each of those layers, and in format version 2, which pyiceberg writes, each snapshot points to one manifest list.

A Delta Lake table keeps an ordered log of commit files instead, in a `_delta_log` folder beside its data, as the [Delta Lake protocol](https://raw.githubusercontent.com/delta-io/delta/v4.4.1/PROTOCOL.md) describes. A DuckLake table keeps its metadata in the catalog file that you attach, and writes its data files into a folder beside that file.

Six hours go in one at a time, into all three formats, and then each table is read back and its totals compared.

[Example: rough-lakehouse](../examples/rough-lakehouse.py)

All three formats report the same row count and the same view total, and each one wrote a data file per hour:

- Iceberg: {{out:rough-lakehouse:iceberg rows}} rows, {{out:rough-lakehouse:iceberg views}} views, {{out:rough-lakehouse:iceberg data files}} data files.
- Delta Lake: {{out:rough-lakehouse:delta rows}} rows, {{out:rough-lakehouse:delta views}} views, {{out:rough-lakehouse:delta data files}} data files.
- DuckLake: {{out:rough-lakehouse:ducklake rows}} rows, {{out:rough-lakehouse:ducklake views}} views, {{out:rough-lakehouse:ducklake data files}} data files.

An assert stops the run if the three formats' row or view totals ever differ. The output then lists the three most-viewed titles over the six hours, read from the Iceberg table alone: `Main_Page`, `メインページ` and `Wikipedia:Hauptseite`, the main pages of the English, Japanese and German editions.

The output carries no snapshot IDs, version numbers or file names, because those change from run to run, and [appending each hour](#append-each-hour) shows how snapshots are labelled instead.

DuckLake needs one extra step on your own machine. Run `INSTALL ducklake` and then `LOAD ducklake` in DuckDB. The book's runs instead load a copy of DuckDB's official, signed `ducklake` extension from a file in the repository, so they run without a network connection. DuckLake also has an inlining default that matters for the file counts: by default, it keeps inserts of 10 rows or fewer in its catalog rather than in a Parquet file. The [DuckLake data inlining page](https://ducklake.select/docs/stable/duckdb/advanced_features/data_inlining) states the default: "Data inlining is enabled by default with a row limit of 10." The example sets the limit to 0, so every insert writes a file, and the file counts mean the same thing in every chapter.

### One load loop, three commit styles {#one-load-loop}

The helper `load_three_formats()` in `examples/lib/lakehouse.py` holds the loop that [rough-lakehouse](#what-a-table-format-adds) calls. The loop writes each hour to all three tables, and each line that writes is one commit in one format:

```python
for hour in hours:
    rows = read_cut_hour(hour)
    iceberg.append(rows)
    write_deltalake(delta_path, rows, mode="append")
    lake.register("hour", rows)
    lake.execute(f"INSERT INTO {DUCKLAKE_ALIAS}.{NAMESPACE}.{TABLE} SELECT * FROM hour")
    lake.unregister("hour")
```

`read_cut_hour` returns one hour of the cut as an Arrow table, with the same five columns in every format. The Iceberg append creates a snapshot. The Delta append creates a new version, and it creates the table on the first call, when the path does not yet hold one. The DuckLake insert writes a Parquet file and records a snapshot in the catalog file. The three calls differ, and the table each one writes is the same six hours of rows. The loop itself checks nothing. It runs the six loads in order and stops if one of them raises an error. The checks come after all six hours are in, when [rough-lakehouse](#what-a-table-format-adds) reads back each format's totals and compares them.

### A commit names the table's files {#files-metadata-and-commit}

A snapshot, in an open table format, is the saved state of a table, or of a whole DuckLake catalog, at one moment. Through it, a reader finds every data file that the table held then, so a query can go back and read the table as it was. The [Apache Iceberg table spec](https://iceberg.apache.org/spec/) defines it in those terms, and a snapshot also records the [operation](#every-commit-is-a-snapshot) that made it.

The spec lists the kinds of operation, and each load in this chapter is the same kind. An append is a write that adds new rows to a table without changing or removing existing ones. In Apache Iceberg, it adds data files and removes none. The spec names that operation `append`, and it is what the snapshot of each load records.

The pageviews table makes this concrete. Each hour you load becomes a data file, and each load is one commit. After the first commit the table holds hour 00's file and nothing else. After the second commit it holds two files, and so on. A data file is never edited. A commit adds files, and the new snapshot names the files the table holds after the commit.

The table's count of data files comes from its snapshot, not from its folder. [rough-lakehouse](#what-a-table-format-adds) prints the number of data files each format reports for the table. That number is what the table says it holds, and a listing of the folder can show a different number.

**Working rule:** Ask the table what it holds, through its current snapshot, and not by listing its folder. The folder holds every file a writer put there, and the snapshot says which of those files the table reads.

## Why each format is taught through a Python library {#why-python-libraries}

The [rough-lakehouse](#what-a-table-format-adds) example wrote each format through a different library, and this section says why. The book writes Apache Iceberg and Delta Lake with the Python libraries that a reader will use to run them: pyiceberg, at version {{version:pyiceberg}}, and deltalake, at version {{version:deltalake}}. DuckDB, at version {{version:duckdb}}, reads what those libraries write. It reads an Iceberg table as an Arrow table from a [scan](#query-with-duckdb), and it reads a Delta table as an Arrow table from a query that deltalake runs. DuckLake is the exception. DuckDB runs DuckLake itself, through its `ducklake` extension, and attaches the table's catalog file. The book does not use DuckDB's `iceberg` or `delta` extensions, and no example runs them.

| Format | Written by | Read by DuckDB through |
| --- | --- | --- |
| Apache Iceberg | pyiceberg, {{version:pyiceberg}} | Arrow table from a scan |
| Delta Lake | deltalake, {{version:deltalake}} | Arrow table from deltalake's `QueryBuilder` |
| DuckLake | DuckDB's `ducklake` extension, on DuckDB {{version:duckdb}} | `ATTACH` to a catalog file |

The choice has a cost. A reader who runs Iceberg through Spark or Trino meets more of the format there, with features this book does not cover. The book names those places and does not teach those engines. The gain is fewer moving parts: each format's own library writes it, and DuckDB reads the output. Each library's version is pinned, and the chapters name the pinned library version, not the version of the format's specification. The pins live in `examples/requirements.txt`, which lists every package with one exact version per line. A reader who installs from that file gets the libraries this chapter ran against. Use the Python version that `examples/.python-version` names, because pip does not select one.

**Working rule:** Write and read each table with the library whose version you pin, and say which version your reads use. Reach for an engine's own extension only when you have measured what the library cannot do for you.

## Land three hours in a table {#land-three-hours}

The [rough-lakehouse](#what-a-table-format-adds) example showed the whole loop, so this section slows it down to one table. Landing a batch takes two steps: create the table, then commit each batch to it. The pageviews table lands with hours 00, 01 and 02 first, so each hour is one commit. That example loads hours 03 to 05 the same way, after the first three. The rest of this section works on the Iceberg table alone, because it has the most to show.

### Create the table in a catalog {#create-catalog-and-table}

An Iceberg table needs a catalog. A catalog, in an open table format, is the registry that query engines use to find a table by its name. It points to the table's current metadata, as in Apache Iceberg, or holds that metadata itself, as in DuckLake. A DuckLake table therefore lives in its catalog file, and a Delta Lake table is found by its path, with no catalog. The book uses pyiceberg's [SQL catalog](#register-iceberg-in-sql-catalog) on SQLite for the Iceberg table. The catalog is one file, and the table's data files go in a warehouse folder beside it. The SQL catalog holds pointers, not metadata or rows. Inside the catalog file, a table name such as `wiki.pageviews_hourly` maps to the location of the table's current metadata file. A commit writes a new metadata file and moves that mapping, so anyone who asks the catalog for the table gets the metadata that the most recent commit wrote. The helper `new_warehouse()` in `examples/lib/lakehouse.py` makes a temporary catalog and warehouse for each run, and removes them when the run ends. Because SQLite is a file and needs no server, the whole catalog runs on a laptop with the network off.

The table has five columns, and its schema says what each one holds:

```python
Schema(
    NestedField(1, "hour_utc", TimestampType(), required=False),
    NestedField(2, "domain_code", StringType(), required=False),
    NestedField(3, "page_title", StringType(), required=False),
    NestedField(4, "views", LongType(), required=False),
    NestedField(5, "response_bytes", LongType(), required=False),
)
```

The `hour_utc` column holds a timestamp without a time zone, in UTC, and the two counts are 64-bit integers. The helper `create_iceberg_table()` creates the table in the catalog, unpartitioned. Chapter 4 adds a [partition spec](#partition-specs-are-versioned) to it.

**Working rule:** Write the schema out in code, with the type each column really has, before the first commit. The types are then decided on purpose, and not by whichever batch happens to arrive first.

### Append each hour as a commit {#append-each-hour}

An append is one commit. Below, pyiceberg creates the table, appends hours 00, 01 and 02 in order, and then lists the snapshots in commit order with their operation and the rows each commit added:

[Example: append-hours](../examples/append-hours.py)

Hour 00 is one row short: the first commit adds {{out:append-hours:snapshot 1 rows added}} rows, and the next two add {{out:append-hours:snapshot 2 rows added}} each. The privacy check removed one row from hour 00, as the data README explains. The three commits leave {{out:append-hours:rows in table}} rows in {{out:append-hours:data files}} data files, one file for each commit.

The operation and the rows added come from the summary that each commit also writes. A snapshot summary, in Apache Iceberg, is the record that each snapshot keeps of what its commit did: the kind of change and, usually, counts such as the rows and files added. It lets you see what changed without reading the table's data. pyiceberg returns the snapshots in commit order, and each commit's operation is `{{out:append-hours:snapshot 1 operation}}`, the append operation the spec defines. The summary is the first place to look when a count is wrong.

The printed labels, `snapshot 1`, `snapshot 2` and `snapshot 3`, stand in for the snapshot IDs. A snapshot ID is the unique number that Apache Iceberg gives to each snapshot, a saved state of a table. A query that names the ID reads the table as it was then, as long as the snapshot and its files are still kept. The spec makes the ID a long integer, and pyiceberg picks the number when the commit is made, so it changes from run to run. Mapping each ID to its position in commit order keeps the printed output the same on every run.

**Working rule:** Make one commit per batch you can name, and compare the rows each commit added with the count you expect from its source before you make the next commit. A wrong count is simpler to trace while its commit is the most recent one, and harder once more commits sit on top of it.

## Query the table with DuckDB {#query-with-duckdb}

With the table in place, you want to ask it questions. DuckDB runs SQL, but an Iceberg table is not a DuckDB table, so the rows reach DuckDB through a scan. A scan, in a table format such as Apache Iceberg, is a read of a table as it stood at one snapshot, or saved state. It uses the table's metadata to find the data files that could hold the rows asked for, then reads only those. The scan here takes every row of the current snapshot, so it reads each data file that the snapshot names. pyiceberg returns the rows as an Arrow table, and the book registers that table with DuckDB under the name `pageviews`. DuckDB then runs ordinary SQL over it, with no Iceberg extension, and sees exactly those rows and nothing that the snapshot does not name.

The next example appends hours 00 to 02 to a fresh table and asks it two questions: which five titles drew the most views in hour 00, and how many views the three hours hold in all. It checks that total against the sum the scan itself gives.

[Example: scan-into-duckdb](../examples/scan-into-duckdb.py)

The list holds the five titles with the most views in hour 00, largest first, with the title as the tie-breaker, and each line shows the views, a tab, then the title. The total in DuckDB is {{out:scan-into-duckdb:total views in DuckDB}} views, the same as the scan's own sum of {{out:scan-into-duckdb:total views in the scan}}, and an assert stops the run if the two ever differ.

A total that matches the scan's sum is a consistency check on one aggregate. It does not show that DuckDB received every row or every value, because a missing row and an extra one, or two values wrong in opposite directions, can leave the sum unchanged. It does not check the top-five query either. A check on a total costs one line, so it is worth running after every change to a query. Checking the rows against their source is the job of the later chapters, which compare each change against the data they came from.

**Working rule:** Read an Iceberg table into DuckDB as the Arrow table from a scan, and compare a total with the scan's own sum as a quick consistency check. A matching sum does not show that every row arrived, so when the rows themselves matter, compare them, as the [sorted digest](#check-copy-with-digest) in chapter 9 does. Then check each query's result against a source you can compare it with.

## What goes wrong in production {#first-table-production-failures}

The first chapter's path is short, and it hides four problems that you will meet in production.

**A repeated load adds the same rows again.** An append adds the data files it is given and removes none, as the spec's definition of the operation says. Nothing in the table keeps a second copy of hour 00 out. A commit that carries a second copy of hour 00 looks like any other commit. [append-hours](#append-each-hour) shows it: the repeated commit's operation is `{{out:append-hours:repeat of hour 00 operation}}`, it adds {{out:append-hours:repeat of hour 00 rows added}} rows, the same count as the first copy, and the table then holds {{out:append-hours:rows in table after the repeat}} rows, with no error. The only record that the load was meant to run once is the count you wrote down before it ran. Chapter 5 shows how to correct rows that were loaded wrongly.

**The folder holds more than the table.** A count of the files in the warehouse folder answers a different question from the count of the table's files. The folder holds every file a writer put there, and a snapshot defines what the table holds. A tool that counts Parquet files in the folder reports a number that the table never promised. Chapters 6 and 7 deal with files that the table no longer reaches.

**Snapshot IDs, versions and snapshot numbers are different kinds of number.** Iceberg IDs are 64-bit values. Delta Lake versions count from 0 in commit order. DuckLake numbers its snapshots as well, and it records a snapshot each time it creates a schema or a table, as well as each time it inserts rows. A script that stores one format's number and reads it as another format's version reads the wrong state.

**A small DuckLake insert writes no file.** By default, DuckLake keeps inserts of 10 rows or fewer in its catalog, so a file count of zero after a small insert is the expected result, not a failure. This book's DuckLake examples set the row limit to 0, except [`ducklake-inlined-delete`](#matrix-changing-and-cleaning-up) in chapter 10, which keeps the default to show that a small delete writes no [delete file](#delete-rows-iceberg-and-delta). A reader who copies an insert into their own catalog should know the default first.

**Working rule:** Write down the row count each commit should add, next to the load that makes it, and compare that count with the commit's summary after every load. The table does not check for a repeated load. A count you wrote down in advance is the check that does.

## Decisions this chapter made {#first-table-decisions}

- **Three examples in this chapter.** `rough-lakehouse` does the whole result in three formats, so each later chapter changes one part of a result the reader has already run. The other two, `append-hours` and `scan-into-duckdb`, build the Iceberg table one commit at a time and read it in DuckDB.
- **Hours 00 to 02 first, then 03 to 05.** The Iceberg examples land three hours and the rough example lands six. Only `rough-lakehouse` totals all six hours.
- **Unpartitioned tables.** Chapter 1 creates tables without a partition spec. Chapter 4 changes the partitioning. The pyiceberg-core package is pinned beside pyiceberg, because the day and hour transforms in chapter 4 need it.
- **Inlining off in the examples.** DuckLake examples set `DATA_INLINING_ROW_LIMIT` to 0, so each insert writes a Parquet file and the file counts mean the same thing wherever the book prints them. Chapter 10's `ducklake-inlined-delete` keeps the default, because its point is that a small delete then writes no delete file.
- **Delta tables are read through deltalake's `QueryBuilder` only.** The reading helper in `examples/lib/lakehouse.py` takes that path, and each later chapter that reads a Delta table uses the same helper.
- **Real data, not a stand-in.** Each example in this chapter reads the cut of the six public dumps that [the data README](../examples/data/README.md) describes. The book ships no generated data for this chapter.
- **SQLite for the Iceberg catalog.** A SQLite file needs no server, so the Iceberg examples run on a laptop with the network off. Those runs also turn off DuckDB's automatic extension download, so a run that needs the network fails instead of fetching.
- **Labels stand in for IDs.** Printed `snapshot 1`, `snapshot 2` and so on stand in for snapshot IDs, so the output does not change from run to run.
