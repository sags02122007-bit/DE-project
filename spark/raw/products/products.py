import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import *

spark = session('raw-products')
try:
    sink = path('raw', 'products')
    # Full snapshot: no date window, sink_has_data or partitionBy is needed.
    # Reference changes are captured by rereading the entire small table.
    query = 'SELECT product_id, category, brand, product_name FROM public.products'
    jdbc(spark, query).write.mode('overwrite').parquet(sink)
finally:
    spark.stop()
