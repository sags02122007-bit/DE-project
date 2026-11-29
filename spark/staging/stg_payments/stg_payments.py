import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from common import *
spark = session('stg-payments')
try:
    day = load_date()
    df = read_window(spark, 'raw', 'payments', 'paid_dt', day, pending=True).select(
        'payment_id', 'order_id', F.col('paid_at').cast('timestamp').alias('paid_at'),
        'payment_status', 'amount',
        ((F.col('payment_status') == 'success') & (F.col('amount') < 0)).alias('is_refund'),
        F.to_date('paid_at').alias('paid_dt'))
    write_window(spark, df, path('staging', 'stg_payments'), 'paid_dt', day, pending=True)
finally:
    spark.stop()
