# Аналитические витрины интернет-магазина

## Назначение

Проект формирует аналитический слой интернет-магазина в Greenplum с помощью dbt. Данные проходят через четыре уровня:

- `raw` — копия таблиц OLTP-базы, загружаемая сервисом `loader`.
- `analytics_staging` — представления `stg_shop__*` с приведением названий и простыми вычисляемыми полями.
- `analytics_intermediate` — представления `int_*` с платёжными итогами, позициями заказов с контекстом и иерархией категорий.
- `analytics_marts` — таблицы фактов и измерений для аналитических запросов.

## Модель данных

Витрины построены по схеме «звезда». Центральные таблицы фактов — `fct_orders` и `fct_order_items`; измерения — `dim_customers`, `dim_products` и `dim_dates`.

### ER-диаграмма

Связи фактов с измерениями показаны по ключам соединения. Один заказ содержит одну или несколько товарных позиций; ключ позиции — пара `(order_id, product_id)`.

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : customer_id
    dim_dates ||--o{ fct_orders : order_date
    fct_orders ||--|{ fct_order_items : order_id
    dim_customers ||--o{ fct_order_items : customer_id
    dim_products ||--o{ fct_order_items : product_id
    dim_dates ||--o{ fct_order_items : order_date

    dim_customers {
        int customer_id PK
        timestamp registered_at
        date registration_date
        string city
        string acquisition_channel
        int first_confirmed_order_id
        timestamp first_confirmed_at
        bigint confirmed_orders_count
        decimal confirmed_revenue
        boolean is_buyer
    }

    dim_products {
        int product_id PK
        string product_name
        string brand
        string category_name
        string parent_category_name
        string root_category_name
    }

    dim_dates {
        date date_day PK
        int year
        int quarter
        int month
        int day_of_week
        boolean is_weekend
    }

    fct_orders {
        int order_id PK
        int customer_id FK
        date order_date FK
        timestamp ordered_at
        string order_status
        decimal order_amount
        decimal paid_amount
        decimal refunded_amount
        decimal net_paid_amount
        bigint successful_payments_count
        timestamp first_paid_at
        boolean is_confirmed
        bigint items_count
    }

    fct_order_items {
        string order_item_id PK
        int order_id FK
        int product_id FK
        int customer_id FK
        date order_date FK
        int quantity
        decimal unit_price
        decimal discount_amount
        decimal line_amount
        boolean is_confirmed
    }
```

### Граф lineage в dbt Docs

![Граф lineage в dbt Docs](docs/lineage.png)

На скриншоте показаны источники, модели staging и intermediate, витрины и бизнес-тесты. Интерактивный граф доступен после выполнения `dbt docs generate` и запуска `dbt docs serve`.

### Зерно и назначение витрин

| Витрина | Зерно | Бизнес-вопрос |
|---|---|---|
| `fct_orders` | Одна строка на нетестовый заказ | Сколько заказов оформлено, какова их сумма и сколько заказов подтверждено оплатой? |
| `fct_order_items` | Одна строка на товар в нетестовом заказе | Какие товары, бренды и категории формируют продажи и выручку после скидок? |
| `dim_customers` | Одна строка на клиента, включая клиентов без покупок | Как отличаются покупатели по каналам привлечения, городу и выручке? |
| `dim_products` | Одна строка на товар | Как распределяется выручка по товарам, брендам и уровням категорий? |
| `dim_dates` | Одна строка на календарный день | Как меняются заказы и продажи по дням, месяцам, кварталам и дням недели? |

### Хранение в Greenplum

| Витрина | Настройка | Обоснование |
|---|---|---|
| `fct_orders` | `DISTRIBUTED BY (order_id)`, `orientation='column'` | Факт распределён по ключу заказа, как `raw.orders`. Колоночное хранение подходит для аналитических запросов, читающих отдельные поля. |
| `fct_order_items` | `DISTRIBUTED BY (order_id)`, `orientation='column'` | Используется тот же ключ распределения, что и у `fct_orders` и `raw.order_items`; соединение позиций с заказом по `order_id` не требует перераспределения строк. |
| `dim_customers` | `DISTRIBUTED REPLICATED` | Небольшой справочник копируется на сегменты, поэтому соединение с фактами не требует пересылки строк измерения. |
| `dim_products` | `DISTRIBUTED REPLICATED` | Справочник товаров доступен на каждом сегменте для локального соединения с фактами. |
| `dim_dates` | `DISTRIBUTED REPLICATED` | Календарь невелик и копируется на сегменты для локального соединения по дате. |

Обе таблицы фактов распределяются по `order_id`. Если распределить их по разным ключам, Greenplum может потребоваться перераспределить строки при соединении фактов по заказу. Измерения небольшого размера хранятся с репликацией.

## Правило подтверждения покупки

Покупка считается подтверждённой, если заказ имеет статус `paid` и по нему есть хотя бы одна успешная платёжная операция, не являющаяся возвратом. Возвраты представлены успешными операциями с отрицательной суммой. В промежуточной модели оплаты и возвраты агрегируются отдельно.

## Заказ 113 и предупреждение о переплате

Тест `assert_no_overcharge` имеет уровень `warn`. В данных у заказа 113 сумма заказа равна 200, но зафиксированы два успешных списания по 200. Сумма списаний составляет 400, то есть на 200 больше стоимости заказа. Тест показывает эту запись как предупреждение; данные не изменяются и предупреждение не отключается.

## Запуск проекта

Команды выполняются из корня проекта. После запуска контейнеров дождитесь завершения загрузки raw-таблиц, затем установите пакет `dbt_utils` и только после этого собирайте модели.

```bash
# Пересоздать учебные базы и запустить сервисы

docker compose down -v
docker compose up -d

# Дождаться завершения загрузки raw

docker compose logs -f loader

# Установить зависимости из packages.yml

docker compose run --rm dbt deps

# Проверить подключение и собрать модели вместе с тестами

docker compose run --rm dbt debug
docker compose run --rm dbt build

# Сформировать и открыть документацию

docker compose run --rm dbt docs generate
docker compose run --rm --service-ports dbt docs serve --host 0.0.0.0 --port 8080 --no-browser
```

После запуска сервера документации откройте `http://localhost:8080`. Команду `dbt deps` нужно выполнить после чистого запуска до `dbt build`: она устанавливает `dbt_utils`, используемый в модели `dim_dates`.

## Проверка результатов

Количество строк в витринах:

```sql
select 'fct_orders' as model_name, count(*) as row_count
from analytics_marts.fct_orders
union all
select 'fct_order_items', count(*)
from analytics_marts.fct_order_items
union all
select 'dim_customers', count(*)
from analytics_marts.dim_customers
union all
select 'dim_products', count(*)
from analytics_marts.dim_products
union all
select 'dim_dates', count(*)
from analytics_marts.dim_dates;
```

Ожидаемые значения на учебных данных:

| Витрина | Строк |
|---|---:|
| `fct_orders` | 135 |
| `fct_order_items` | 425 |
| `dim_customers` | 40 |
| `dim_products` | 13 |
| `dim_dates` | 133 |

Дополнительные проверки:

- Подтверждённых заказов — 106, сумма — 91 620,00.
- Сумма `line_amount` по подтверждённым позициям — 91 620,00.
- В `dim_customers` — 29 покупателей и 11 клиентов без покупок.
- У клиента 1 первая подтверждённая покупка — заказ 101; всего 9 покупок на 7 280,00.
- У клиента 40 `is_buyer = false`, `first_confirmed_at = NULL`.
- Категория товара 11 (`Pot A`): `Home > Kitchen > Cookware`.
- Категория товара 12 (`Case B`): `Electronics > Accessories > Cases`.
- Выручка по корневым категориям: `Electronics` — 59 994,28; `Home` — 31 625,72.
- Календарь охватывает период с 2026-03-01 по 2026-07-11 включительно. Его границы вычисляются по всем заказам в `stg_shop__orders`, в том числе тестовым.
- `assert_no_overcharge` должен показать предупреждение по заказу 113.

Для проверки распределения таблиц в Greenplum:

```sql
select
    c.relname,
    pg_get_table_distributedby(c.oid) as distribution,
    am.amname as storage
from pg_class c
join pg_namespace n on n.oid = c.relnamespace
left join pg_am am on am.oid = c.relam
where n.nspname = 'analytics_marts'
  and c.relkind = 'r';
```


## Домашнее задание 2: Spark → MinIO

Spark-пайплайн добавлен в тот же репозиторий и запускается отдельным Compose-проектом
`de_spark`. Стенд dbt из `compose.yaml` сохранён. Новый стенд использует собственные
PostgreSQL, MinIO и Spark Standalone; открыты только локальные порты MinIO
`127.0.0.1:19000` (API) и `127.0.0.1:19001` (консоль).

```bash
docker compose -f compose.spark.yaml build
docker compose -f compose.spark.yaml up -d

# Все снимки, затем полный пайплайн и проверки за две даты, каждую дважды.
docker compose -f compose.spark.yaml exec -T ubuntu-vm \
  bash spark_check/runner.sh

# Одна дата после первоначальной загрузки справочников.
docker compose -f compose.spark.yaml exec -T ubuntu-vm \
  bash spark_check/run_check.sh --load-date 2026-03-05

# Отдельная загрузка.
docker compose -f compose.spark.yaml exec -T ubuntu-vm \
  bash spark/raw/orders/orders.sh --load-date 2026-03-05
```

Рабочий каталог внутри `ubuntu-vm`: `/home/student/study/store_hse`.
Названия каталогов и пары `.py`/`.sh` соответствуют заданию. Общие настройки и
функции находятся в `spark/common.py`, параметры `spark-submit` — в `spark/submit.sh`.
Все задания запускаются в Standalone client mode: один executor, один core,
executor/driver по 1g, dynamic allocation выключен. Версии Spark и JDBC/S3 JAR
зафиксированы в `spark/runtime/Dockerfile`. MinIO собирается из официального
репозитория с тегом `RELEASE.2025-04-22T22-12-26Z`.

`customers`, `products`, `product_categories`, `order_items` загружаются полными
снимками без партиционирования. У `order_items` отсутствует временная колонка для
инкремента. `orders`, `payments`, `events` при пустом приёмнике загружаются полностью,
далее — за полуоткрытое окно `[load_date - 3 дня; load_date)`. JDBC-фильтр выполняет
PostgreSQL. Платежи с `paid_at IS NULL` включаются при каждом запуске и попадают в
`paid_dt=__HIVE_DEFAULT_PARTITION__`. Время сессии — UTC.

Начиная со staging, источники читаются с фильтром по колонке партиционирования.
Запись использует `overwrite` и `partitionBy` при `partitionOverwriteMode=dynamic`:
партиции вне окна сохраняются. Дополнительно удаляются только партиции внутри окна,
для которых больше нет строк, и опустевшая NULL-партиция платежей. Это устраняет
устаревшие данные, которые сам dynamic overwrite удалить не способен. Пайплайн
рассчитан на последовательные запуски; параллельные записи в одну таблицу не поддерживаются.

`intermediate` воспроизводит SQL задания: LEFT JOIN заказов и агрегатов платежей,
нули вместо отсутствующих сумм/счётчиков, NULL для `first_paid_at`. В витрину попадают
только нетестовые заказы. Фильтрация платежей соответствует окну из задания; это
не расчёт полной истории платежей заказа за пределами окна.

`spark_check/check.py` сравнивает мультимножества строк с независимыми запросами
PostgreSQL через `exceptAll`, проверяет ключи, число колонок и типы. До запуска
снимаются метаданные файлов вне окна; после запуска проверяется их неизменность.
`runner.sh` сначала проверяет граничные случаи на временном S3-префиксе
(очистка pending, пустое окно, пустой приёмник), затем повторяет каждую дату дважды. JSONL-журнал `spark_check/checks.log`
содержит `run_id` и `load_date`; журнал, снимки проверки и Python-кеши исключены из Git.

Встроенные пароли предназначены для изолированного учебного стенда. Для подключения
к другому стенду доступны переменные `JDBC_URL`, `PG_USER`, `PG_PASSWORD`,
`S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKET`, `SPARK_MASTER` и
`SPARK_DRIVER_HOST` (передаются в окружение `ubuntu-vm`).
