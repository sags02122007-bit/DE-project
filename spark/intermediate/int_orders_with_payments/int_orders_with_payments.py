import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common import *
spark = session('int-orders-with-payments')
try:
    day = load_date()
    orders = read_window(spark, 'staging', 'stg_orders', 'order_date', day)
    payments = read_window(spark, 'staging', 'stg_payments', 'paid_dt', day, pending=True)
    successful = (F.col('payment_status') == 'success') & ~F.col('is_refund')
    totals = payments.groupBy('order_id').agg(
        F.count(F.when(successful, 1)).alias('successful_payments_count'),
        F.coalesce(F.sum(F.when(successful, F.col('amount'))), F.lit(0)).alias('paid_amount'),
        F.coalesce(-F.sum(F.when(F.col('is_refund'), F.col('amount'))), F.lit(0)).alias('refunded_amount'),
        F.min(F.when(successful, F.col('paid_at'))).alias('first_paid_at'),
        *[F.count(F.when(F.col('payment_status') == status, 1)).alias(f'{label}_operations_count')
          for status, label in [('success','success'), ('failed','failed'), ('pending','pending')]])
    joined = orders.join(totals, on='order_id', how='left')
    zero_fields = ['successful_payments_count', 'paid_amount', 'refunded_amount',
                   'success_operations_count', 'failed_operations_count', 'pending_operations_count']
    # LEFT JOIN keeps unpaid orders; first_paid_at deliberately remains NULL.
    for name in zero_fields:
        joined = joined.withColumn(name, F.coalesce(F.col(name), F.lit(0)))
    df = joined.select(
        'order_id', 'customer_id', 'ordered_at', 'order_date', 'order_status', 'order_amount',
        'is_test_order', 'successful_payments_count', 'paid_amount', 'refunded_amount',
        (F.col('paid_amount') - F.col('refunded_amount')).alias('net_paid_amount'),
        'first_paid_at',
        ((F.col('order_status') == 'paid') & (F.col('successful_payments_count') > 0)).alias('is_confirmed'),
        'success_operations_count', 'failed_operations_count', 'pending_operations_count')
    write_window(spark, df, path('intermediate', 'int_orders_with_payments'), 'order_date', day)
finally:
    spark.stop()
