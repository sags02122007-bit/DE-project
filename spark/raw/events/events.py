import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import *

spark = session('raw-events')
try:
    sink = path('raw', 'events')
    day = load_date()
    initial = not sink_has_data(spark, sink)
    where = '' if initial else ' WHERE ' + sql_window('event_time', day, pending=False)
    query = 'SELECT event_id, customer_id, event_time, event_type, product_id, session_id FROM public.events' + where
    df = jdbc(spark, query).withColumn('event_dt', F.to_date('event_time'))
    # event_time is NOT NULL: no default (NULL) partition can occur.
    write_window(spark, df, sink, 'event_dt', day, pending=False, initial=initial)
finally:
    spark.stop()
