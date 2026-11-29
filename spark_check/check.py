"""Compare the pipeline to independent PostgreSQL SQL and guard old partitions."""
import argparse
import json
import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'spark'))
from common import *

parser = argparse.ArgumentParser()
parser.add_argument('--load-date', required=True, type=date.fromisoformat)
parser.add_argument('--run-id', required=True)
parser.add_argument('--log-file', default='checks.log')
parser.add_argument('--snapshot-file', required=True)
parser.add_argument('--snapshot-only', action='store_true')
args = parser.parse_args()
spark = session('check-homework-2')
spark.sparkContext.setLogLevel('WARN')

partitioned = [
    ('raw', 'orders', 'order_created_dt'), ('raw', 'payments', 'paid_dt'),
    ('raw', 'events', 'event_dt'), ('staging', 'stg_orders', 'order_date'),
    ('staging', 'stg_payments', 'paid_dt'),
    ('intermediate', 'int_orders_with_payments', 'order_date'),
    ('marts', 'fct_orders', 'order_date')]


def log(name, ok, **details):
    row = dict(timestamp=datetime.now(timezone.utc).isoformat(), run_id=args.run_id,
               load_date=str(args.load_date), check=name, ok=bool(ok), **details)
    with open(args.log_file, 'a') as stream:
        stream.write(json.dumps(row, ensure_ascii=False) + '\n')
    print(json.dumps(row, ensure_ascii=False), flush=True)
    if not ok:
        raise AssertionError(name)


def outside_snapshot():
    result = {}
    lower = str(args.load_date - timedelta(days=3))
    upper = str(args.load_date)
    for layer, table, column in partitioned:
        uri = path(layer, table)
        p, fs = filesystem(spark, uri)
        if not fs.exists(p):
            continue
        files = fs.listFiles(p, True)
        while files.hasNext():
            item = files.next()
            file = item.getPath().toString()
            if not file.endswith('.parquet'):
                continue
            token = f'/{column}='
            if token not in file:
                continue
            value = file.split(token, 1)[1].split('/', 1)[0]
            if value == '__HIVE_DEFAULT_PARTITION__' or lower <= value < upper:
                continue
            result[file] = [item.getLen(), item.getModificationTime()]
    return result


def compare(name, actual, query, keys, columns=None):
    expected = jdbc(spark, query).persist()
    actual = actual.persist()
    try:
        if columns is not None:
            log(name + '.column_count', len(actual.columns) == columns,
                actual=len(actual.columns), expected=columns)
        log(name + '.column_names', set(actual.columns) == set(expected.columns))
        actual = actual.select(*expected.columns)
        # Compare multisets, not just counts; duplicate rows cannot disappear in EXCEPT ALL.
        extra = actual.exceptAll(expected).limit(1).count()
        missing = expected.exceptAll(actual).limit(1).count()
        log(name + '.postgres_equivalence', extra == 0 and missing == 0,
            actual=actual.count(), expected=expected.count())
        log(name + '.unique_key', actual.groupBy(*keys).count().filter('count > 1').limit(1).count() == 0)
    finally:
        actual.unpersist()
        expected.unpersist()


try:
    if args.snapshot_only:
        Path(args.snapshot_file).parent.mkdir(parents=True, exist_ok=True)
        Path(args.snapshot_file).write_text(json.dumps(outside_snapshot(), sort_keys=True))
        log('outside_window.snapshot', True)
    else:
        before = json.loads(Path(args.snapshot_file).read_text())
        now = outside_snapshot()
        # Initial full raw loads may add historical partitions; existing outside-window
        # objects must still be present with exactly the same size and modification time.
        changed = [key for key, value in before.items() if now.get(key) != value]
        log('outside_window.unchanged', not changed, changed=changed)
        day = args.load_date
        ow = sql_window('order_created_at', day)
        pw = sql_window('paid_at', day, pending=True)
        ew = sql_window('event_time', day)
        for table, key in [('customers','customer_id'), ('products','product_id'),
                           ('product_categories','category_id')]:
            compare('raw.' + table, spark.read.parquet(path('raw',table)),
                    f'SELECT * FROM public.{table}', [key])
        compare('raw.order_items', spark.read.parquet(path('raw','order_items')),
                'SELECT * FROM public.order_items', ['order_id','product_id'])
        compare('raw.orders', read_window(spark,'raw','orders','order_created_dt',day),
                f'SELECT *, order_created_at::date AS order_created_dt FROM public.orders WHERE {ow}', ['order_id'])
        compare('raw.payments', read_window(spark,'raw','payments','paid_dt',day,True),
                f'SELECT *, paid_at::date AS paid_dt FROM public.payments WHERE {pw}', ['payment_id'])
        compare('raw.events', read_window(spark,'raw','events','event_dt',day),
                f'SELECT *, event_time::date AS event_dt FROM public.events WHERE {ew}', ['event_id'])
        orders_sql = f"""SELECT order_id, customer_id, order_created_at AS ordered_at,
            order_created_at::date AS order_date, status AS order_status,
            total_amount AS order_amount, status = 'test' AS is_test_order
            FROM public.orders WHERE {ow}"""
        payments_sql = f"""SELECT payment_id, order_id, paid_at, payment_status, amount,
            payment_status = 'success' AND amount < 0 AS is_refund, paid_at::date AS paid_dt
            FROM public.payments WHERE {pw}"""
        orders = read_window(spark,'staging','stg_orders','order_date',day)
        payments = read_window(spark,'staging','stg_payments','paid_dt',day,True)
        compare('stg_orders', orders, orders_sql, ['order_id'], 7)
        compare('stg_payments', payments, payments_sql, ['payment_id'], 7)
        log('staging.types', dict(orders.dtypes)['order_date'] == 'date'
            and dict(orders.dtypes)['ordered_at'] == 'timestamp'
            and dict(orders.dtypes)['is_test_order'] == 'boolean'
            and dict(payments.dtypes)['is_refund'] == 'boolean'
            and dict(payments.dtypes)['paid_dt'] == 'date')
        int_sql = f"""WITH orders AS ({orders_sql}), payments AS ({payments_sql}),
          order_payments AS (
            SELECT order_id,
            count(*) FILTER (WHERE payment_status = 'success' AND NOT is_refund) AS successful_payments_count,
            coalesce(sum(amount) FILTER (WHERE payment_status = 'success' AND NOT is_refund),0) AS paid_amount,
            coalesce(-sum(amount) FILTER (WHERE is_refund),0) AS refunded_amount,
            min(paid_at) FILTER (WHERE payment_status = 'success' AND NOT is_refund) AS first_paid_at,
            count(*) FILTER (WHERE payment_status = 'success') AS success_operations_count,
            count(*) FILTER (WHERE payment_status = 'failed') AS failed_operations_count,
            count(*) FILTER (WHERE payment_status = 'pending') AS pending_operations_count
            FROM payments GROUP BY order_id)
          SELECT o.*, coalesce(p.successful_payments_count,0) AS successful_payments_count,
            coalesce(p.paid_amount,0) AS paid_amount, coalesce(p.refunded_amount,0) AS refunded_amount,
            coalesce(p.paid_amount,0)-coalesce(p.refunded_amount,0) AS net_paid_amount,
            p.first_paid_at, o.order_status = 'paid' AND coalesce(p.successful_payments_count,0)>0 AS is_confirmed,
            coalesce(p.success_operations_count,0) AS success_operations_count,
            coalesce(p.failed_operations_count,0) AS failed_operations_count,
            coalesce(p.pending_operations_count,0) AS pending_operations_count
          FROM orders o LEFT JOIN order_payments p ON o.order_id=p.order_id"""
        intermediate = read_window(spark,'intermediate','int_orders_with_payments','order_date',day)
        compare('int_orders_with_payments', intermediate, int_sql, ['order_id','order_date'],16)
        mart_sql = f"""SELECT order_id,customer_id,order_date,ordered_at,order_status,order_amount,
            paid_amount,refunded_amount,net_paid_amount,successful_payments_count,first_paid_at,is_confirmed
            FROM ({int_sql}) i WHERE NOT is_test_order"""
        compare('fct_orders', read_window(spark,'marts','fct_orders','order_date',day),
                mart_sql, ['order_id','order_date'],12)
        log('all_checks_passed', True)
finally:
    spark.stop()
