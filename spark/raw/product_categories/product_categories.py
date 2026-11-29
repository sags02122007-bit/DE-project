import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from common import *

spark = session('raw-product_categories')
try:
    sink = path('raw', 'product_categories')
    # Full snapshot: no date window, sink_has_data or partitionBy is needed.
    # Reference changes are captured by rereading the entire small table.
    query = 'SELECT category_id, parent_category_id, category_name FROM public.product_categories'
    jdbc(spark, query).write.mode('overwrite').parquet(sink)
finally:
    spark.stop()
