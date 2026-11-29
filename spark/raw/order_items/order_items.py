import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import *

spark = session('raw-order_items')
try:
    sink = path('raw', 'order_items')
    # Full snapshot: no date window, sink_has_data or partitionBy is needed.
    # No creation/update timestamp exists, so a three-day increment cannot be defined.
    query = 'SELECT order_id, product_id, quantity, unit_price, discount_amount FROM public.order_items'
    jdbc(spark, query).write.mode('overwrite').parquet(sink)
finally:
    spark.stop()
