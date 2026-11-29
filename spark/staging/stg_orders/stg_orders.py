import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common import *
spark = session('stg-orders')
try:
    day = load_date()
    df = read_window(spark, 'raw', 'orders', 'order_created_dt', day).select(
        'order_id', 'customer_id',
        F.col('order_created_at').cast('timestamp').alias('ordered_at'),
        F.to_date('order_created_at').alias('order_date'),
        F.col('status').alias('order_status'),
        F.col('total_amount').alias('order_amount'),
        (F.col('status') == 'test').alias('is_test_order'))
    write_window(spark, df, path('staging', 'stg_orders'), 'order_date', day)
finally:
    spark.stop()
