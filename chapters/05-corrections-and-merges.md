---
chapter_id: corrections-and-merges
---

# Correct rows with deletes, updates and merges

Rows already committed can be changed too: this chapter deletes, upserts and merges them in Iceberg, Delta Lake and DuckLake, says what each write does to the files, and counts the snapshots a pyiceberg upsert adds.

So far the table only grows. Every write in [chapter 1](#append-each-hour) appended to `wiki.pageviews_hourly`, a table the source sometimes redelivers an hour into.

## Late data arrives as a correction {#late-data-as-correction}

The first delivery of hour 02 reached the table in [chapter 1](#append-each-hour) with the counts the source sent at the time. A later delivery of the same hour carries corrected counts for some pages, and one page the first delivery left out. The pages in the correction are the same pages as before, so the table needs to change rows in place. Appending the corrected hour would store every page twice, once with each count.

The write therefore has to match rows, and it matches them by key. A key is the column, or set of columns, whose values identify one row in a table. Updates and merges use it to find the existing row that an incoming row changes. For the pageviews table, the key is `hour_utc`, `domain_code` and `page_title` together.

In this book, a correction is a batch of rows that arrives after a table was loaded, to change some of its rows and add any that it lacks, matched by key. A write that does both is usually called an [upsert](#upsert-corrected-hour). Writing a correction is therefore a question about keys, and the write answers it with one rule: a key must identify one row in the batch you write. pyiceberg enforces that rule, and DuckLake at the pinned DuckDB doesn't. This chapter does not test a repeated key in a deltalake merge.

A correction usually arrives as the whole hour, re-delivered, and not as a few rows. Sending the whole hour keeps the batch self-contained, because the write decides row by row what changed. The cost is that every row of the hour is compared, not only the corrected ones. Because every row is compared, pyiceberg can count only the rows whose values differ, and a rerun of the same batch changes nothing.

Corrections here are built in code, from the real cut of [chapter 1](#land-three-hours). The helper `hour_corrections` halves the counts of 20 page titles in hour 02, rounding down. The late row is a copy of the hour's first row, with a page title that the first delivery never had. Only the correction batch is generated; the pageviews rows are the ones chapter 1 cut.

**Working rule:** Before you write a correction, check that its batch holds each key once. pyiceberg refuses a batch with a repeated key, but DuckLake at the pinned DuckDB writes it without an error, so the check is yours to run. The [production section](#corrections-production-failures) shows the failures.

## Delete rows, and what each format writes {#delete-rows-iceberg-and-delta}

A delete is a change that removes the rows that match a condition, called a predicate, such as every row for one customer. In an open table format, earlier states of the table still hold those rows until the old files are cleaned up. The current table loses the rows in every format, but the files that held them can be handled in two ways.

The first rewrites those files at once. Copy-on-write is a way for a table format to apply deletes and updates: the writer makes a new copy, with the change made, of every data file that holds an affected row. Writes cost more, and reads stay fast because nothing has to be merged. For a delete, the new copy leaves out the deleted rows.

The second puts the rewrite off. Merge-on-read is a way for a table format to apply deletes and updates: the writer leaves the data files alone and records the changes in separate small files. Writes are cheap, and every read has to combine the two. For a delete, the separate file is a delete file. A delete file, in a table format such as Apache Iceberg or DuckLake, records which rows in the table's data files have been deleted. Readers skip those rows, so a delete doesn't have to rewrite the data files straight away.

The two libraries take the predicate in different forms. pyiceberg takes an expression object, built here from `EqualTo` and `LessThan`. deltalake takes a SQL string, which reads like the `WHERE` clause a reader already knows. The delete below uses both forms on the same rows, so you can compare them directly.

The delete removes the hour 02 rows with fewer than 180 views, a threshold this chapter chose. The cut in [chapter 1](#land-three-hours) keeps only the most-viewed rows in each hour, so a predicate for fewer than two views matches nothing. pyiceberg then warns with `UserWarning: Delete operation did not match any records` and writes no snapshot, as its [source](https://raw.githubusercontent.com/apache/iceberg-python/pyiceberg-0.12.0/pyiceberg/table/__init__.py) shows. A threshold of 180 catches a few of the least-viewed rows in hour 02, which is enough to show what a delete writes.

[Example: delete-low-views](../examples/delete-low-views.py)

All three formats delete the same number of rows: {{out:delete-low-views:Iceberg deleted rows}} in Iceberg, {{out:delete-low-views:Delta Lake deleted rows}} in Delta Lake and {{out:delete-low-views:DuckLake deleted rows}} in DuckLake, but the files they rewrite differ.

Iceberg rewrote {{out:delete-low-views:Iceberg data files rewritten}} data file, the one that held hour 02, and leaves {{out:delete-low-views:Iceberg remaining rows}} rows. Delta Lake removes the same rows, leaves {{out:delete-low-views:Delta Lake remaining rows}}, and rewrote {{out:delete-low-views:Delta Lake data files rewritten}} file. Both formats rewrote the file for hour 02 and left the other five hours alone, because a file is the unit a copy-on-write delete replaces.

DuckLake's `DELETE` leaves {{out:delete-low-views:DuckLake remaining rows}} rows and rewrites no data file. Its data files stay at {{out:delete-low-views:DuckLake data files before}} before the delete and {{out:delete-low-views:DuckLake data files after}} after it, and the delete writes {{out:delete-low-views:DuckLake delete files written}} delete file.

The cost of the Iceberg and Delta Lake deletes follows the size of the files they touch, not the number of rows they remove. {{out:delete-low-views:Iceberg deleted rows}} rows went, and {{out:delete-low-views:Iceberg data files rewritten}} whole file was rewritten to remove them. A table whose matches are spread across many files pays for each of those files. So the cost depends on where the matching rows sit.

Each library reports its own counts, and this example computes the deleted rows as the rows before minus the rows after, so the deleted and remaining counts agree by construction. The rewritten-file counts come from the library: the Iceberg snapshot summary's `deleted-data-files` and the `num_removed_files` metric that deltalake returns from `delete`.

### Copy-on-write and merge-on-read {#copy-on-write-and-merge-on-read}

The two write styles trade cost between the writer and the reader. Copy-on-write makes the write expensive and the read cheap: a reader gets the rows as the files hold them, with nothing to apply. Merge-on-read makes the write cheap, because it writes only the positions of the deleted rows, and it moves the cost to reads until something rewrites the data files.

{{fig:rows-written-to-delete}} counts what each format writes to delete {{out:figure-rows-written-to-delete:Iceberg deleted rows}} rows: copy-on-write pays for the file, merge-on-read for the rows.

![Copy-on-write rewrites the rest of a file, and merge-on-read writes only the deleted rows' positions](../examples/figures/rows-written-to-delete.svg "Rows of data, or positions in a delete file, written by the same delete")

[Example: figure-rows-written-to-delete](../examples/figure-rows-written-to-delete.py)

Iceberg wrote {{out:figure-rows-written-to-delete:Iceberg rows written by the delete}} rows of a file that held {{out:figure-rows-written-to-delete:hour 02 file rows before the delete}}, and Delta Lake wrote {{out:figure-rows-written-to-delete:Delta Lake rows written by the delete}}. DuckLake's delete file lists {{out:figure-rows-written-to-delete:DuckLake positions written by the delete}} positions.

The three formats in this chapter differ as follows.

| Format | Library at the pins | How the library writes a delete at the pins | Shown in this chapter |
| --- | --- | --- | --- |
| Iceberg | pyiceberg {{version:pyiceberg}} | Copy-on-write. `delete` rewrites the data files that contain matching rows and writes no delete files. With `write.delete.mode` set to merge-on-read, pyiceberg warns "Merge on read is not yet supported, falling back to copy-on-write" ([source](https://raw.githubusercontent.com/apache/iceberg-python/pyiceberg-0.12.0/pyiceberg/table/__init__.py)). | Yes, in the delete example |
| Delta Lake | deltalake {{version:deltalake}} | Copy-on-write. The file with matching rows is rewritten, and the log records the old file as removed. | Yes, in the delete example |
| DuckLake | DuckDB {{version:duckdb}} | Merge-on-read. `DELETE` writes a delete file and leaves the data file in place. | Yes, in the delete example |

The DuckLake row is shown by the delete example, which counts the delete file and the data files that stay in place. The [DuckLake documentation on deletion vectors](https://ducklake.select/docs/stable/duckdb/advanced_features/deletion_vectors) describes an experimental option that records deleted row positions in `.puffin` files. That option is off by default, and this chapter does not turn it on. The cost of reading through delete files is not measured here. A reader of a merge-on-read table pays that cost on every scan until the data files are rewritten, so measure it on the reader's own table.

Delta Lake has an option of the same kind. A deletion vector, in a table format such as Delta Lake, is a compact record of which rows in one data file have been deleted, by their position in the file. Readers skip those rows, so a delete doesn't have to rewrite the data file. That makes deletion vectors Delta's merge-on-read option, not a third write style, and this book does not use them. At the pins, deltalake {{version:deltalake}} does not write a deletion vector: `delete` on a table with the feature enabled still rewrites the file. The [Delta protocol](https://raw.githubusercontent.com/delta-io/delta/v4.4.1/PROTOCOL.md) requires the deletion-vectors feature in a table's reader and writer features when the table uses deletion vectors, and enabling the feature adds it to both. `QueryBuilder`, which this book uses for every Delta read, reads such a table. `to_pyarrow_table` and `to_pyarrow_dataset` refuse it, because the table declares the feature. So this book keeps the feature off, and its Delta deletes are copy-on-write.

**Working rule:** Expect copy-on-write deletes to cost a file rewrite for each file that holds a match. Prefer predicates whose matches sit in few files, such as one hour, and batch the deletes that you know about into one write. Merge-on-read suits a table where writes are frequent and reads can pay for the delete files until something rewrites them.

## Upsert a corrected hour {#upsert-corrected-hour}

An upsert is a write that updates the rows that a table already has and inserts those it lacks, matching them by [key](#late-data-as-correction), the columns that identify a row. It is the right write for a correction, because the corrected hour holds the keys that the table already has, and the late row holds a key the table does not have yet. A plain append would store the corrected rows next to the originals, so every page in the hour would appear twice.

The next two subsections show pyiceberg's method and DuckLake's SQL `MERGE` with the same batch.

The key finds the row that a change applies to, and it decides when two incoming rows are the same row. Too narrow a key collapses two real rows into one, and too wide a key inserts a second copy. The key here is `hour_utc`, `domain_code` and `page_title`, the identity the cut gives each row in [chapter 1](#land-three-hours). The batches in the examples hold each key once.

### Upserts in pyiceberg {#upserts-in-pyiceberg}

pyiceberg's `upsert` takes an Arrow table of rows and the columns that form the key, passed as `join_cols`. It returns the count of rows it updated and the count it inserted. A row counts as updated only when a non-key column changed, so a row that is identical to the table is not counted as updated. Copy-on-write still rewrites such a row when its file also holds a changed row.

Send the corrected hour and the late row through one `upsert`, and count what the call leaves in the table's history.

[Example: redeliver-hour-upsert](../examples/redeliver-hour-upsert.py)

One `upsert` call is not one commit: this one wrote {{out:redeliver-hour-upsert:snapshots added}} snapshots to update {{out:redeliver-hour-upsert:rows updated}} rows and insert {{out:redeliver-hour-upsert:rows inserted}}. The snapshot list shows what each one recorded.

The first snapshot is an overwrite. It deletes {{out:redeliver-hour-upsert:snapshot 7 records deleted}} rows, the rows of the hour-02 file, and adds back {{out:redeliver-hour-upsert:snapshot 7 records added}} of them unchanged. The next two are appends. The second adds {{out:redeliver-hour-upsert:snapshot 8 records added}} changed rows, and the third adds {{out:redeliver-hour-upsert:snapshot 9 records added}} row, the late row. The labels come from `snapshot_labels`, so the numbers are the commit order.

In the [pyiceberg {{version:pyiceberg}} source](https://raw.githubusercontent.com/apache/iceberg-python/pyiceberg-0.12.0/pyiceberg/table/__init__.py), `upsert` calls `overwrite` only when some rows changed, and `append` for the new rows only when there are some. `overwrite` writes two snapshots, a delete and an append. The library records the first as `overwrite`, because it also writes rows back. So a batch with changed and new rows adds three snapshots, one with only changed rows adds two, and one with only new rows adds one. Count them in the snapshot list, not from the library's call.

Running the same upsert again changes nothing: it reports {{out:redeliver-hour-upsert:rows updated on second upsert}} updated rows and {{out:redeliver-hour-upsert:rows inserted on second upsert}} inserted. The second run finds every key already at its corrected value, so a correction sent twice does not change the table twice, which is what makes a retry safe.

**Working rule:** Use `upsert` with `join_cols` set to the key, and read its counts from the result. Count the snapshots from the snapshot list, and do not assume one commit per call. Run the same batch again when you are unsure whether the first write landed, and check that the second run reports no updates.

### MERGE in DuckLake {#merge-in-ducklake}

DuckLake takes the same correction as a `MERGE`. `MERGE` is a SQL statement that applies a batch of rows to a table in one step. It matches each incoming row to the table, usually by key, and says what to do in each case, such as update the row that matches and insert the one that doesn't. The statement names the target table, the source batch and the key, which goes in its `ON` clause, and each `WHEN` clause covers the matched or the unmatched rows. The statement below is the one the example after it runs.

```sql
MERGE INTO lake.wiki.pageviews_hourly AS t
USING batch AS s
ON t.hour_utc = s.hour_utc AND t.domain_code = s.domain_code AND t.page_title = s.page_title
WHEN MATCHED AND t.views <> s.views THEN UPDATE SET views = s.views
WHEN NOT MATCHED THEN INSERT (hour_utc, domain_code, page_title, views, response_bytes)
    VALUES (s.hour_utc, s.domain_code, s.page_title, s.views, s.response_bytes)
```

The `WHEN NOT MATCHED` branch also inserts `response_bytes`, which is 0 in every row of the cut, so the late row's value is 0 too.

The `AND t.views <> s.views` condition matters. Without it, the `MERGE` would update and count every matched row, so a rerun would count them all again. With it, a matched row whose counts already agree is left alone and not counted. No example runs the statement without the condition, so the claim about a rerun without it is a reading of the statement, not a measured count.

[Example: merge-correction-ducklake](../examples/merge-correction-ducklake.py)

Like the upsert, the merge is safe to rerun: it changes {{out:merge-correction-ducklake:rows changed by the merge}} rows the first time and {{out:merge-correction-ducklake:rows changed by the same merge again}} the second, and the table ends with {{out:merge-correction-ducklake:rows in table}} rows, the six hours and the late row.

The changed count adds the two kinds of change together, so the split needs the source size. Of the {{out:merge-correction-ducklake:source rows}} rows in the batch, {{out:merge-correction-ducklake:source rows matched}} match a key already in the table, so the only row without a match is the late row. The rows inserted are the source rows minus the matched rows, here {{out:merge-correction-ducklake:source rows}} minus {{out:merge-correction-ducklake:source rows matched}}. The rows updated are the changed rows minus the rows inserted. A count of matched rows alone gives neither number.

DuckLake is attached with inlining off in these examples, as [chapter 1](#files-metadata-and-commit) explains, so each load writes data files rather than rows in the catalog. The merge's counts are of rows.

**Working rule:** Write a `MERGE` with a `WHEN MATCHED AND` condition that compares the columns you update, so that a rerun changes nothing. Count the source's repeated keys before you run it, and stop when the count is above zero. At the pinned DuckDB, DuckLake no longer refuses a merge that matches one target row to two source rows, as the [production section](#corrections-production-failures) shows.

## Merge a changed label into the domains table {#merge-domains-table}

The second table in this book, `wiki.domains`, maps each domain code to a language, which makes it a dimension table. A dimension table is a table in a data warehouse that describes the things being measured, such as customers, products or dates, usually with one row for each. Queries join it to a fact table, which holds the events or amounts, to filter and group them. Here the pageviews table holds the counts and `wiki.domains` holds their labels, and a merge suits a few labels that change at once. The point is that the same statement shape works on a dimension table, and the [rule about conditions](#merge-in-ducklake) applies there too.

An `UPDATE` would change the label. The `MERGE` shape also has a `WHEN NOT MATCHED` clause, which inserts a domain code the table does not hold yet, so a feed that adds a domain can use the same statement. This table lives only in DuckLake, so the merge runs there. The pageviews table is merged in DuckLake in [MERGE in DuckLake](#merge-in-ducklake). In a pipeline, the label you merge here is the label that [chapter 8's join](#join-tables-from-two-catalogs) returns.

[Example: merge-domains-label](../examples/merge-domains-label.py)

Merging one label, `fr` from `French` to `French (France)`, changes {{out:merge-domains-label:rows changed by the merge}} row, and a second run of the same merge changes {{out:merge-domains-label:rows changed by the same merge again}}. The table starts with the four rows from the book's own data, and the sorted table at the end of the output shows each domain with its label.

**Working rule:** Merge a dimension table with the same `WHEN MATCHED AND` condition as a fact table, and run the merge a second time to check that it changes nothing. A label change reaches every query that joins to the dimension, so review the label you are about to merge.

## What goes wrong in production {#corrections-production-failures}

Corrections go wrong in practice through a repeated key, a loop of single-row deletes and a snapshot count that surprises whoever reads the history. Each one is cheap to check before the write and expensive to find afterwards, so the checks belong in the job that writes the batch.

**A repeated key in the batch.** A correction sent twice, or two rows with the same key from a bad join, makes the batch invalid. This example sends one corrected row twice. Before any write, it counts the keys that appear more than once in the batch, the check a pipeline should run, and asserts the count. Then it sends the batch to both formats.

[Example: duplicate-source-keys](../examples/duplicate-source-keys.py)

The check finds {{out:duplicate-source-keys:repeated keys in the batch}} repeated key, the row the example doubled. pyiceberg finds it too and refuses the upsert before it writes anything: the Iceberg upsert raises a `ValueError`, and the table still holds {{out:duplicate-source-keys:Iceberg rows after the failed upsert}} rows.

The DuckLake merge at the pinned DuckDB raises no error. It reports {{out:duplicate-source-keys:rows the DuckLake merge changed}} changed rows for {{out:duplicate-source-keys:corrected keys in the batch}} corrected keys, so it applied the repeated key twice. The table still holds {{out:duplicate-source-keys:DuckLake rows after the merge}} rows, and the repeated key holds the corrected value, in one row, on every run. Both copies in this batch carry the same value, so the result doesn't depend on which copy the merge applied last, and the book doesn't test two copies that differ. At the book's previous DuckDB pin, the same merge refused the batch with an `InvalidInputException` that named the cause, a target row that matched more than one source row. The [DuckDB release notes](https://github.com/duckdb/duckdb/releases/tag/v2.0.1) for the pinned version don't mention the change.

The lesson outlasts either behaviour: don't rely on the engine to refuse a repeated key, because this one did and then stopped. Count the batch's repeated keys before the merge, as the example does, and stop the write when the count is above zero. A job that only catches a refusal now writes the batch. Delta Lake's merge with a repeated key is not tested here ([see the first section](#late-data-as-correction)).

**A loop of single-row deletes.** Copy-on-write makes each delete a commit that rewrites the files that hold its matches. Ten deletes in a loop rewrite the file that holds their matches ten times and leave ten snapshots or versions behind. The cost model, not a measurement here, is what suggests it. Collect the rows to delete, then write one delete with a predicate that covers them.

**A snapshot count that surprises the reader.** A single upsert with changed rows and new rows adds {{out:redeliver-hour-upsert:snapshots added}} snapshots in the [run above](#upserts-in-pyiceberg). A reader who expects one commit per change will find the history longer than the change log. The snapshots stay in the table's metadata until they are expired, which [chapter 7](#snapshots-keep-files-alive) covers, and each one keeps the files it refers to.

**How you'd notice.** Each of these shows up in a number you already log. The rows-updated and rows-inserted counts from pyiceberg's result, and the changed-rows count from a merge, should match the batch you sent. A rerun that reports changes means the batch differs from what you think it is. A snapshot count that grows faster than the snapshots you expect per load (up to three for an upsert) points at a non-idempotent retry, such as an append sent twice. The refusals show up as exceptions, so a job that catches them and continues will look healthy while its table stays behind.

**Working rule:** Check the batch for repeated keys before any write, and treat a refusal as a bug in the batch, not a transient fault. Gather deletes into one write. Count snapshots from the snapshot list when you audit a correction.

## Decisions this chapter made {#corrections-decisions}

- Corrections are matched on the key `hour_utc`, `domain_code` and `page_title`, and a batch must hold each key once before it is written.
- The delete example uses a threshold of 180 views, because the cut keeps only the most-viewed rows in each hour, so a threshold of two matches nothing.
- Iceberg and Delta Lake deletes are copy-on-write, and their examples show the files they rewrite. DuckLake `DELETE` writes a delete file and leaves the data files in place, and the same example shows that.
- Deletion vectors are not used. At the pins, deltalake {{version:deltalake}} does not write them, and enabling the feature makes `to_pyarrow_table` and `to_pyarrow_dataset` refuse the table.
- Upserts and merges are checked by running them twice: the second run changes no rows.
- Snapshot counts are read from the snapshot list. The chapter does not treat one call as one commit.
- The DuckLake examples turn inlining off, as [chapter 1](#what-a-table-format-adds) explains, so the counts describe data files.
- The corrections are built in code, and the late row is generated, so what these examples show is the write path, not the history of a real correction.
- The duplicate-key example counts the batch's repeated keys and asserts the count before any write, so the check is part of its run, and it prints what each format then does with the batch.
- The chapter has no Delta Lake upsert or merge example, so it makes no claim about deltalake's merge beyond the delete.
- The late row and the correction share one batch, so one call shows both an update and an insert.
