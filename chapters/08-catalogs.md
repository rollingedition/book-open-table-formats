---
chapter_id: catalogs
---

# Register tables in a catalog and query them from DuckDB

In this chapter you register an Iceberg table in a SQL [catalog](#create-catalog-and-table), attach a DuckLake catalog, open a Delta Lake table by its path, and run one DuckDB statement that joins a table from Iceberg with a table from DuckLake. You also learn what each catalog holds, and what happens to a table when its catalog and its data files disagree.

The earlier chapters opened each table by its own route: a catalog object for Iceberg, a file for DuckLake, a folder for Delta Lake. [The first table](#create-catalog-and-table) registered `wiki.pageviews_hourly` in an Iceberg SQL catalog under the name `local`. This chapter explains what that name does, and what each format uses in its place. It also adds a second table, `wiki.domains`. It is a {{out:attach-ducklake:rows written}}-row list of domain codes and the language each one is in. That table lives in the DuckLake catalog, and [the join section](#join-tables-from-two-catalogs) joins it to the Iceberg pageviews.

## What a catalog holds {#what-a-catalog-holds}

Ask where `wiki.pageviews_hourly` lives, and the answer depends on the format. Underneath, every format stores a table as data files plus [metadata](#what-a-table-format-adds). The metadata names the table's current state: its schema, its partition spec and, directly or through manifest files, the data files of its current snapshot or version. Each commit writes new metadata and moves the table to it. The catalog is the registry that maps a table's name to the place where its current metadata is. For Iceberg, a reader that asks the catalog for `wiki.pageviews_hourly` gets a pointer to the metadata, and then reads the data files that the metadata lists.

For Iceberg, the catalog holds pointers, not the rows. The Parquet files stay in the warehouse folder, and the catalog says where to start reading. Names have a second level as well: `wiki` is a namespace, and every Iceberg table name in this book is a namespace and a table name joined by a dot.

Choosing a catalog comes down to two questions: who writes the table, and what reads it. A table that one job writes and one engine reads can live in a file-based catalog and be found by its path. A table that several engines read needs a name each of them can resolve, which is what a [SQL catalog](#register-iceberg-in-sql-catalog) or a service provides. We recommend one catalog for each table, and a record next to the table that names its catalog and its owner. A join across catalogs, as [the join section](#join-tables-from-two-catalogs) shows, works in one session. It does not make the two catalogs one.

The three formats in this book use three different catalogs:

| Format | What names the table | Where the current metadata is |
| --- | --- | --- |
| Iceberg | A SQL catalog object, here named `local` | The catalog's database, which points at the metadata file |
| DuckLake | The catalog file, attached by path | Inside the catalog file |
| Delta Lake | Nothing; the table's folder path | In the table's folder |

Iceberg also has a catalog of another kind, which is a service and not a file. The Iceberg REST catalog is a standard HTTP API through which query engines find Apache Iceberg tables and commit changes to them. Any service can implement it, so one client can work with many catalogs. Its [REST catalog page](https://iceberg.apache.org/rest-catalog-spec/) specifies the API with OpenAPI, and says the protocol uses change-based commits, so the service can resolve conflicts and retry on its side, and that the catalog service writes the root metadata. This chapter runs no REST catalog. Each one needs a running service, and the examples here run offline with no service. The book does not compare the products that implement the protocol.

A catalog can hold more than names. Classifications and retention rules are table metadata too. [*Data Governance as Code*](https://rollingedition.com/data-governance-as-code) covers them, and this book does not teach them.

**Working rule:** Before you write to a table, find out which catalog or path names it, and back up that catalog along with the data folder. Parquet files do not name a table. The catalog does, as [the failure section](#catalog-production-failures) shows.

## Register a table in a SQL catalog {#register-iceberg-in-sql-catalog}

A SQL catalog is an Apache Iceberg catalog that keeps its list of tables, with the location of each one's current metadata file, in a relational database such as SQLite. It needs no separate catalog service. In pyiceberg it is the `SqlCatalog` class. You give it a `uri` for the database and a `warehouse` for the folder where it writes data files and metadata. This book uses a SQLite file for the database and a local folder for the warehouse. The [pyiceberg configuration page](https://py.iceberg.apache.org/configuration/) says the SQL catalog needs a database behind it, and warns that SQLite is not built for concurrency and suits exploratory or development use. These examples are for development, so that limit does not change anything in them. A production catalog needs a database that several writers can use.

The next example opens the same catalog file a second time, with the same name, and reads the table through that second object. It then registers a second name for the table's metadata, and shows what a catalog object with a different name can see.

[Example: register-iceberg-table](../examples/register-iceberg-table.py)

The second object reads {{out:register-iceberg-table:rows read through the second object}} rows of `wiki.pageviews_hourly`, the three hours that [chapter 1](#land-three-hours) landed. pyiceberg stores each table under the catalog name you pass to `SqlCatalog`. An object with the same name finds the same tables.

The catalog and the warehouse folder are a pair. The catalog holds the locations of the metadata files, and those locations sit under the folder that the `warehouse` property names. A copy of the catalog file without the warehouse folder, or the folder without the file, gives you pointers to files that are not there. Back up both, and move both together.

Each process opens its own catalog object, and none shares state with another. Two objects in one process stand in for two processes here.

A loaded table keeps the state it had when it was loaded. An object from before the fourth hour's append still reads {{out:register-iceberg-table:rows in the loaded object after another append}} rows, where a reload reads {{out:register-iceberg-table:rows after a reload}}. A process that loads a table at its start and reads it at its end reads the state from the start. It has to reload to see the commits made in between.

**Working rule:** Open a SQL catalog file with one name everywhere in your code, and reload a table before you read it when another writer may have committed since you loaded it. Keep SQLite for one writer at a time, and use a database built for concurrent writers before you run several.

### Register a table from its metadata file {#register-from-metadata-file}

`register_table(identifier, metadata_location)` adds a name for an existing metadata file. The [pyiceberg API page](https://py.iceberg.apache.org/api/) gives it as the way to register a table from its metadata, and says that passing `overwrite=True` replaces an entry that already exists. The example registers the table's metadata under `archive.pageviews_copy`, in a namespace it creates first. The archive name reads the same rows as the original table, {{out:register-iceberg-table:rows in archive copy}} of them. Both names point at the same metadata, and the registration writes no data files.

In this book, a registered name is a second name for an Apache Iceberg table, added to a catalog by pointing it at one of the table's metadata files. It doesn't follow changes made through the original name, so the first commit through either name splits the table in two. The two still share the old data files. Treat a second name as a read route, and not as a backup.

[Example: registered-names-split](../examples/registered-names-split.py)

A commit through either name moves only that name's pointer. After a commit through the original, the registered name still reads {{out:registered-names-split:archive rows after a commit through wiki}} rows, where the original reads {{out:registered-names-split:wiki rows after a commit through wiki}}. After two commits through the registered name, it reads {{out:registered-names-split:archive rows after two commits through archive}} rows, and the original still reads {{out:registered-names-split:wiki rows after two commits through archive}}.

The two names still list {{out:registered-names-split:data files both names list}} of the same data files.

**Working rule:** Keep one writer name for each table. Register a metadata file under a second name only for a read you will remove afterwards, and pass `overwrite=True` only when you mean to replace that entry.

## Attach a DuckLake catalog {#attach-ducklake-catalog}

DuckLake's catalog is a database file, and DuckDB attaches it with an `ATTACH` statement that starts with `ducklake:` and gives the file's path. The data path, in DuckLake, is the storage location where a catalog's tables keep their Parquet files, such as a folder. It's given when the catalog is created and is recorded in the catalog, so later connections need only the catalog. The [DuckLake connecting page](https://ducklake.select/docs/stable/duckdb/usage/connecting) describes both steps. The helper `connect_ducklake` loads DuckLake into the DuckDB session with downloads off, and `attach_ducklake` runs the `ATTACH` for a catalog file under a folder.

The next example creates `wiki.domains` in a fresh DuckLake catalog, detaches it, and attaches the file again with no data path. It then lists the tables in the `wiki` schema of the file.

[Example: attach-ducklake](../examples/attach-ducklake.py)

The {{out:attach-ducklake:rows written}} rows of `wiki.domains` are written, and {{out:attach-ducklake:rows after re-attach}} rows read back after the re-attach. The table list shows one table in the `wiki` schema, `domains`. The second attach needed no data path, because the file already held it. The listing comes from the catalog, not from the data folder. The catalog file holds the list of tables, and the data folder holds the bytes. Losing the first loses the names even when the second is intact, as [the failure section](#catalog-production-failures) shows.

The [same connecting page](https://ducklake.select/docs/stable/duckdb/usage/connecting) says that DuckLake inlines small inserts into the catalog database, with a default limit of 10 rows. The helper this chapter uses sets the inlining limit to 0, so every insert in these examples becomes a Parquet file in the data folder, the setting [chapter 1](#what-a-table-format-adds) explains. Without that setting, a small table lives in the catalog file, and a copy of the data folder would not hold its rows. That is one reason the catalog file needs a backup of its own.

**Working rule:** Back up a DuckLake catalog file with the data folder, and copy the file while no session has it attached. Give the data path when you create a catalog, and attach later with the catalog file alone.

## Find a table by path, with no catalog {#find-delta-by-path}

A Delta Lake table in this book is a folder. It has no catalog, and nothing in this book's setup names it apart from its path. The `deltalake` package opens the folder with `DeltaTable(path)`, and every read goes through that path. The three appends in the next example are versions 0, 1 and 2.

[Example: open-delta-by-path](../examples/open-delta-by-path.py)

The table's current version is {{out:open-delta-by-path:delta version}}, and it reads {{out:open-delta-by-path:rows at that version}} rows. Version 0 holds {{out:open-delta-by-path:rows at version 0}} rows, the first hour alone. The rows here come through `read_delta`, which returns an Arrow table. The [decisions](#catalog-decisions) at the end of this chapter say why the book reads Delta tables that way.

The path is the whole name, so a typo in it is a missing table. The example opens a folder that does not exist, and `DeltaTable` raises `TableNotFoundError`. The error names the path it tried, but only once the wrong path has been used, so the check belongs in the code that builds the path.

A path is a good name for a table that one job writes and a few jobs read. It needs no service and no setup. It has costs, though. A path does not say which namespace a table is in, so two tables with the same folder name in different places look identical to a reader. An engine that wants to find the table by name has nothing to look up. The Delta tables in this book are small and local, and the path is enough for them. A shared lake read by several engines needs a catalog for its Delta Lake tables, and this book does not teach one.

**Working rule:** Keep each Delta table's path in one place your code reads, such as a configuration value, and open the table once at the start of a job to confirm the path. A path that does not exist is an error, not an empty table.

## Join tables from two catalogs {#join-tables-from-two-catalogs}

DuckDB can query an Arrow table that a library hands it, and a DuckLake table that is attached to the same session, in one statement. The Iceberg table leaves pyiceberg as an Arrow table through `scan_arrow`. DuckDB registers that table under a name, and the join reads `wiki.domains` through the attached catalog. The book does not load DuckDB's `iceberg` extension for this, so the Iceberg side is the Arrow table and nothing else.

[Example: join-pageviews-and-domains](../examples/join-pageviews-and-domains.py)

Every domain code in the pageviews is in the {{out:attach-ducklake:rows written}}-row dimension. The join matches {{out:join-pageviews-and-domains:joined rows}} pageview rows to a language and leaves {{out:join-pageviews-and-domains:rows with no language}} without one. The top three by views are the same page, `Main_Page` on the English domain.

The join key is `domain_code`, a string on both sides. A join on a key that differs in case or in trailing spaces matches nothing: the joined-row count would drop to 0, and the count of rows with no language would equal the table's row count. Check the key on both sides, in the same session, before you trust a join.

The query works because both sides meet in one DuckDB session. It does not make the two tables one. Each keeps its own commits, and the Arrow table is a snapshot of the Iceberg table at the moment `scan_arrow` ran. A join over a table that another writer is changing reads whatever state was current at that moment.

We recommend a cross-catalog join for lookups like this one: a small dimension table that stays in its own catalog, read by a query over a large table. When one table appears in almost every query that reads another, copy it into the catalog those queries use. Chapter 9 copies a table between formats and [checks each copy](#check-copy-with-digest), and that check is the step to take before you move a table anywhere.

**Working rule:** Join across catalogs in one session only when the side you read as Arrow fits in memory. Choose its state before you read it, and count the rows that find no match, which should be zero.

## What goes wrong in production {#catalog-production-failures}

The symptoms are usually small: a count that stops moving, a namespace that is missing, or a read error on a table that was read before. Each case here starts from one of them.

Only the last failure below has no example.

**The wrong catalog name.** The last line of [register-iceberg-table](#register-iceberg-in-sql-catalog) opens the same file under the name `other`. Listing the namespace then fails with `NoSuchNamespaceError: Namespace does not exist: wiki`. The table is still in the file. The SQL catalog scopes its tables by catalog name, so the second name sees an empty catalog. The message names the namespace, not the name, so the error looks like a missing schema. A job that builds its catalog name from configuration can fail this way after a small edit. You notice it at the first read, not at the write, so log the catalog name at the start of the job.

**The stale pointer.** A process that loads a table and reads it much later reads the state from when it loaded. [register-iceberg-table](#register-iceberg-in-sql-catalog) showed {{out:register-iceberg-table:rows in the loaded object after another append}} rows in the loaded object, where a reload shows {{out:register-iceberg-table:rows after a reload}}. Nothing fails. The job runs and reports fewer rows than the table holds. You notice it when two jobs disagree about a count, so keep the load next to the read.

**The catalog file replaced by an empty one.** The next example attaches a fresh, empty catalog file to the data folder of a live catalog, then runs `ducklake_delete_orphaned_files` with `cleanup_all => true`. The [DuckLake cleanup page](https://ducklake.select/docs/stable/duckdb/maintenance/cleanup_of_files) shows `cleanup_all` deleting all orphaned files, and `dry_run` listing them instead. It defines an [orphan](#find-orphan-files) as a file that the catalog you run it against does not track. A fresh catalog tracks nothing, so every Parquet file in the folder is an orphan to it.

[Example: ducklake-orphan-cleanup-hazard](../examples/ducklake-orphan-cleanup-hazard.py)

A fresh catalog is enough to delete the live data. Before the cleanup, the live catalog's data is in {{out:ducklake-orphan-cleanup-hazard:parquet files, live catalog}} Parquet file. The dry run with `cleanup_all` lists {{out:ducklake-orphan-cleanup-hazard:files the dry run lists}} file, which the real run deletes, and afterwards the folder holds {{out:ducklake-orphan-cleanup-hazard:parquet files after cleanup_all}} Parquet files.

A count check passes here, and that is the trap: it does not show missing files. The live catalog still names the table, and it answers `count(*)` with {{out:ducklake-orphan-cleanup-hazard:count through the live catalog}}, from the catalog's statistics. Reading its columns fails with `{{out:ducklake-orphan-cleanup-hazard:reading the live catalog}}`.

The safe order begins with what the example skipped. Back up the catalog file first. Run the cleanup with `dry_run => true` against the catalog that owns the data folder, and read the list. Run it for real only when every listed file is one you know is orphaned. Never run `cleanup_all => true` against a catalog you have not confirmed.

**Two writers on one SQLite catalog.** The pyiceberg documentation says SQLite is not built for concurrency. This chapter does not show what two writers do to the SQL catalog, so the book does not claim that they are safe. The stale-pointer example is the nearest case it does show: an object loaded before a commit reads the older state, and no error is raised. A writer that holds an old object does not write against that old state. At the pinned version of pyiceberg, an append through such an object is retried against the new metadata and commits on top of the newer state. The book makes no claim for other operations, or for two processes on one SQLite catalog. The reload rule in [the SQL catalog section](#register-iceberg-in-sql-catalog) applies to reads.

**Working rule:** Run an orphan cleanup with `dry_run => true` first, against the catalog that owns the data folder, and read the list before any real run. If the catalog file is missing or empty, restore it before you run anything that deletes files.

## Decisions this chapter made {#catalog-decisions}

- **Iceberg is registered in a pyiceberg SQL catalog on SQLite, with a local warehouse.** The book has one catalog name, `local`, and every example uses it. The pyiceberg documentation describes SQLite for development, and the examples are development examples.
- **Iceberg tables reach DuckDB as Arrow tables.** The book does not use DuckDB's `iceberg` extension, so the examples read Iceberg data through `scan_arrow`.
- **Delta Lake tables are found by path, and the book teaches no Delta catalog.** Every Delta example opens a folder, and a missing folder is an error.
- **Delta tables are read through `QueryBuilder` only.** This is a measurement from the book's build, not a primary source. At the pinned versions, the other Arrow conversion methods aborted the process at exit in about 17 of 20 runs. The `QueryBuilder` path aborted in none of 24 runs, including reads of earlier versions.
- **DuckLake is loaded by `connect_ducklake`, with downloads off.** Every example runs offline on the pinned DuckDB.
- **The cleanup hazard runs in a temporary folder and prints counts only.** The book shows the failure so the order of the safe steps is clear. It does not print file names, which change on every run.
- **Each example prints counts and labelled values only,** for the reason in [chapter 1](#first-table-decisions): the output then reads the same on every run and on every machine.
- **REST catalogs have no runnable example.** They need a network, so the chapter describes the protocol from its page and makes no claim about any product.
