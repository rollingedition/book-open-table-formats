"""Sends a batch with one key twice to an Iceberg upsert and to a DuckLake MERGE, and prints what each does with it. The point rests on the first line, the count of repeated keys a check finds before any write, and on the DuckLake lines: the merge accepts the batch without an error."""

import pyarrow as pa
import pyarrow.compute as pc

from lib.lakehouse import KEY, hour_corrections, load_three_formats, new_warehouse, read_cut_hour, safe_error, scan_arrow, sql_rows

MERGE = """
MERGE INTO lake.wiki.pageviews_hourly AS t
USING batch AS s
ON t.hour_utc = s.hour_utc AND t.domain_code = s.domain_code AND t.page_title = s.page_title
WHEN MATCHED AND t.views <> s.views THEN UPDATE SET views = s.views
WHEN NOT MATCHED THEN INSERT (hour_utc, domain_code, page_title, views, response_bytes)
    VALUES (s.hour_utc, s.domain_code, s.page_title, s.views, s.response_bytes)
"""


def main():
    with new_warehouse() as wh:
        iceberg, _, lake = load_three_formats(wh, range(6))
        corrected = hour_corrections(read_cut_hour(2))
        # A corrected row, sent twice: the batch holds two rows with one key.
        before = read_cut_hour(2)["views"].to_pylist()  # the cut's views, to find the rows the correction changed
        changed = [i for i, after in enumerate(corrected["views"].to_pylist()) if after != before[i]]
        doubled = pa.concat_tables([corrected, corrected.slice(changed[0], 1)])

        # The check a pipeline runs before any write: count the keys that appear more than once in the batch.
        repeated = pc.sum(pc.greater(doubled.group_by(list(KEY)).aggregate([([], "count_all")])["count_all"], 1)).as_py()
        assert repeated == 1, repeated  # the one corrected row sent twice; a pipeline stops the write here when it is above 0
        print("repeated keys in the batch:", repeated)
        print("corrected keys in the batch:", len(changed))

        try:
            iceberg.upsert(doubled, join_cols=list(KEY))
            print("Iceberg upsert: no error")
        except Exception as exc:
            print("Iceberg upsert:", safe_error(exc, wh))  # safe_error replaces the warehouse path, so no local path is printed
        print("Iceberg rows after the failed upsert:", scan_arrow(iceberg).num_rows)

        # MERGE returns the number of target rows it changed, counted once per source row; a refusal would end the run here
        print("rows the DuckLake merge changed:", sql_rows(lake, MERGE, batch=doubled)[0][0])
        print("DuckLake rows after the merge:", lake.execute("SELECT count(*) FROM lake.wiki.pageviews_hourly").fetchall()[0][0])
        # both copies carry the corrected count, so either one winning leaves one row with that count
        views = sql_rows(lake, "SELECT t.views, r.views FROM lake.wiki.pageviews_hourly t JOIN repeat r USING (hour_utc, domain_code, page_title)",
                         repeat=doubled.slice(doubled.num_rows - 1, 1))  # the last row is the copy the example appended
        assert len(views) == 1 and views[0][0] == views[0][1], views
        print("repeated key holds the correction: yes")

if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # the redacted error is what a reader sees
        print(safe_error(exc))
        raise SystemExit(1)
