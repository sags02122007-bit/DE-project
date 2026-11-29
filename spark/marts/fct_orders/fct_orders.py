import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common import *
spark = session('fct-orders')
try:
    day = load_date()
    df = read_window(spark, 'intermediate', 'int_orders_with_payments', 'order_date', day)
    df = df.filter(~F.col('is_test_order')).select(
        'order_id', 'customer_id', 'order_date', 'ordered_at', 'order_status', 'order_amount',
        'paid_amount', 'refunded_amount', 'net_paid_amount', 'successful_payments_count',
        'first_paid_at', 'is_confirmed')
    write_window(spark, df, path('marts', 'fct_orders'), 'order_date', day)
finally:
    spark.stop()
