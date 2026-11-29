import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import *

spark = session('raw-orders')
try:
    sink = path('raw', 'orders')
    day = load_date()
    initial = not sink_has_data(spark, sink)
    where = '' if initial else ' WHERE ' + sql_window('order_created_at', day, pending=False)
    query = 'SELECT order_id, customer_id, order_created_at, status, total_amount FROM public.orders' + where
    df = jdbc(spark, query).withColumn('order_created_dt', F.to_date('order_created_at'))
    write_window(spark, df, sink, 'order_created_dt', day, pending=False, initial=initial)
finally:
    spark.stop()
