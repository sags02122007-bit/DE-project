import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import *

spark = session('raw-payments')
try:
    sink = path('raw', 'payments')
    day = load_date()
    initial = not sink_has_data(spark, sink)
    where = '' if initial else ' WHERE ' + sql_window('paid_at', day, pending=True)
    query = 'SELECT payment_id, order_id, paid_at, payment_status, amount FROM public.payments' + where
    df = jdbc(spark, query).withColumn('paid_dt', F.to_date('paid_at'))
    # NULL paid_at is stored in paid_dt=__HIVE_DEFAULT_PARTITION__.
    write_window(spark, df, sink, 'paid_dt', day, pending=True, initial=initial)
finally:
    spark.stop()
