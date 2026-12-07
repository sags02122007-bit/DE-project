"""Ежедневные витрины магазина: 133 интервала фиксированного набора raw."""
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path('/opt/hw3/sql')
CONNECTION_ID = 'trino_shop'


def run_sql(filename, day=None):
    # Файлы и подключение читаются только при выполнении задачи, не при импорте DAG.
    sql = (SQL_DIR / filename).read_text(encoding='utf-8')
    if day is not None:
        sql = sql.replace('{{ ds }}', day)
    TrinoHook(trino_conn_id=CONNECTION_ID).run(sql, split_statements=True)


@dag(
    dag_id='hw3_shop',
    description='raw → staging → intermediate → facts → dimensions → check',
    schedule='0 0 * * *',
    # MIN/MAX даты заказа в фиксированном raw: 2026-03-01 / 2026-07-11.
    # end_date включителен для logical date: последний интервал 11–12 июля.
    start_date=pendulum.datetime(2026, 3, 1, tz='UTC'),
    end_date=pendulum.datetime(2026, 7, 11, tz='UTC'),
    catchup=True,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        'owner': 'student',
        'retries': 2,
        'retry_delay': timedelta(seconds=30),
        'execution_timeout': timedelta(minutes=10),
    },
    tags=['homework-3', 'shop', 'iceberg'],
)
def hw3_shop():
    @task
    def staging():
        run_sql('staging.sql')

    @task
    def intermediate():
        run_sql('intermediate.sql')

    @task
    def facts():
        run_sql('facts.sql', get_current_context()['ds'])

    @task
    def dimensions():
        run_sql('dimensions.sql')

    @task
    def check():
        day = get_current_context()['ds']
        sql = (SQL_DIR / 'check_day.sql').read_text(encoding='utf-8')
        violations = TrinoHook(trino_conn_id=CONNECTION_ID).get_records(
            sql.replace('{{ ds }}', day))
        if violations:
            raise AirflowException(f'Проверка за {day} обнаружила нарушения: {violations!r}')

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
