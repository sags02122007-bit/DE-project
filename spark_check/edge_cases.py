"""Regression checks for empty output partitions and pending transitions."""
import sys
import uuid
from datetime import date, timedelta
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'spark'))
from common import *

spark = session('edge-cases')
spark.sparkContext.setLogLevel('WARN')
day = date(2026, 3, 6)
table = 'edge_' + uuid.uuid4().hex
uri = path('_checks', table)
schema = 'id long, paid_dt date'
try:
    original = spark.createDataFrame([
        (1, day-timedelta(days=4)), (2, day-timedelta(days=2)),
        (3, None), (4, day)], schema)
    write_window(spark, original, uri, 'paid_dt', day, pending=True, initial=True)
    newer = spark.createDataFrame([(20, day-timedelta(days=2))], schema)
    write_window(spark, newer, uri, 'paid_dt', day, pending=True)
    actual = spark.read.parquet(uri)
    assert {r.id for r in actual.collect()} == {1,20,4}, 'stale pending or outside-window change'
    write_window(spark, spark.createDataFrame([], schema), uri, 'paid_dt', day, pending=True)
    assert {r.id for r in spark.read.parquet(uri).collect()} == {1,4}, 'empty window retained stale rows'
    # A wholly empty table must retain readable types for downstream jobs.
    empty_uri = path('_checks', table + '_empty')
    write_window(spark, spark.createDataFrame([], schema), empty_uri, 'paid_dt', day, initial=True)
    empty = read_window(spark, '_checks', table + '_empty', 'paid_dt', day, pending=True)
    assert empty.count() == 0 and dict(empty.dtypes)['paid_dt'] == 'date'
    assert not sink_has_data(spark, empty_uri), 'schema-only output is not data'
    print('EDGE_CASES_PASSED: pending removal, empty window, boundary preservation, empty schema',flush=True)
finally:
    for target in (uri, path('_checks', table + '_empty')):
        p, fs = filesystem(spark, target)
        fs.delete(p, True)
    spark.stop()
