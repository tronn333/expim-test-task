# Задание №1. Архитектура и структура данных EXPIM

## 1. Схема архитектуры (Modular Monolith + Event-Driven Ingestion)

Для этапа MVP и дальнейшего поэтапного развития оптимален **модульный монолит** на **Python (FastAPI) + PostgreSQL + Redis + Taskiq/Celery** с фронтендом на **React / TypeScript**. Такой подход исключает лишнюю инфраструктурную сложность на старте, но обеспечивает строгую изоляцию доменов и готовые точки расширения.

```mermaid
graph TD
    subgraph External["Внешние источники"]
        OZ["Ozon Seller API"]
        WB["Wildberries API"]
    end

    subgraph Ingestion["Слой интеграции"]
        W["Workers\nTaskiq / Redis"]
        NORM["Адаптеры\nOzon / WB"]
        RAW["Raw Events\nСырой JSON"]
    end

    subgraph Core["Ядро: PostgreSQL"]
        PIM["Каталог SKU\nproducts"]
        ORD["Заказы\norders"]
        FIN["Финансы\nLedger"]
        INV["Учет FIFO\nbatches"]
    end

    subgraph Outbox["Расширения"]
        BUS["Event Bus\nRedis Streams"]
        BI["Аналитика\nДашборды"]
        AI["ИИ-агенты\nMCP / LLM"]
        BOT["Боты\nTelegram"]
    end

    OZ -->|API| W
    WB -->|API| W
    W --> RAW
    RAW --> NORM
    NORM --> PIM
    NORM --> ORD
    NORM --> FIN
    ORD --> INV
    INV --> FIN
    FIN --> BUS
    BUS --> BI
    BUS --> AI
    BUS --> BOT
```

---

## 2. Основные сущности и ER-диаграмма БД

```mermaid
erDiagram
    products ||--o{ marketplace_listings : "маппинг МП"
    products ||--o{ purchase_batches : "закупается партиями"
    products ||--o{ order_items : "продается в заказах"

    suppliers ||--o{ purchase_orders : "поставки"
    purchase_orders ||--o{ purchase_batches : "содержит партии"

    orders ||--o{ order_items : "позиции заказа"
    order_items ||--o{ fifo_allocations : "списание по FIFO"
    purchase_batches ||--o{ fifo_allocations : "расходуется в"

    orders ||--o{ financial_transactions : "начисления и удержания МП"
    products ||--o{ financial_transactions : "прямые расходы на SKU"

    products {
        uuid id PK
        string internal_sku UK
        string name
        string category
        timestamp created_at
    }

    marketplace_listings {
        uuid id PK
        uuid product_id FK
        string marketplace
        string external_sku
        string external_product_id
        string barcode
    }

    suppliers {
        uuid id PK
        string name
        timestamp created_at
    }

    purchase_orders {
        uuid id PK
        uuid supplier_id FK
        string status
        timestamp ordered_at
    }

    purchase_batches {
        uuid id PK
        uuid product_id FK
        uuid purchase_order_id FK
        int qty_initial
        int qty_remaining
        numeric unit_cost
        string currency
        timestamp received_at
    }

    orders {
        uuid id PK
        string marketplace
        string external_order_id UK
        string status
        timestamp ordered_at
        timestamp updated_at
    }

    order_items {
        uuid id PK
        uuid order_id FK
        uuid product_id FK
        int qty
        numeric sale_price
    }

    fifo_allocations {
        uuid id PK
        uuid order_item_id FK
        uuid batch_id FK
        int qty_allocated
        numeric cost_snapshot
        boolean is_reverted
    }

    financial_transactions {
        uuid id PK
        string idempotency_key UK
        string marketplace
        uuid order_id FK
        uuid product_id FK
        string tx_type
        numeric amount
        date accrual_date
        timestamp synced_at
    }
```

## 3. SQL-описание структуры ключевых таблиц (PostgreSQL)

```sql
-- 1. Мастер-каталог товаров (единый источник правды)
CREATE TABLE products (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    internal_sku VARCHAR(64) UNIQUE NOT NULL,
    name VARCHAR(255) NOT NULL,
    category VARCHAR(128),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 2. Маппинг идентификаторов Ozon и Wildberries на единый товар
CREATE TABLE marketplace_listings (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id UUID NOT NULL REFERENCES products(id) ON DELETE RESTRICT,
    marketplace VARCHAR(16) NOT NULL CHECK (marketplace IN ('ozon', 'wb')),
    external_sku VARCHAR(128) NOT NULL,        -- Артикул продавца (offer_id / supplierArticle)
    external_product_id VARCHAR(128) NOT NULL, -- ID карточки МП (sku / nmId)
    barcode VARCHAR(64),
    UNIQUE (marketplace, external_product_id)
);

-- 3. Поставщики и закупочные заказы
CREATE TABLE suppliers (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE purchase_orders (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    supplier_id UUID REFERENCES suppliers(id) ON DELETE RESTRICT,
    status VARCHAR(32) NOT NULL DEFAULT 'received',
    ordered_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 4. Партии закупок (основа для расчета себестоимости по FIFO)
CREATE TABLE purchase_batches (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id UUID NOT NULL REFERENCES products(id) ON DELETE RESTRICT,
    purchase_order_id UUID REFERENCES purchase_orders(id) ON DELETE SET NULL,
    qty_initial INT NOT NULL CHECK (qty_initial > 0),
    qty_remaining INT NOT NULL CHECK (qty_remaining >= 0 AND qty_remaining <= qty_initial),
    unit_cost NUMERIC(12, 2) NOT NULL CHECK (unit_cost >= 0), -- Цена закупки + доп. расходы на ед.
    currency VARCHAR(8) NOT NULL DEFAULT 'RUB',
    received_at TIMESTAMPTZ NOT NULL, -- Строгая хронология оприходования
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_batches_fifo ON purchase_batches (product_id, received_at ASC) WHERE qty_remaining > 0;

-- 5. Заказы и позиции продаж с маркетплейсов
CREATE TABLE orders (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    marketplace VARCHAR(16) NOT NULL CHECK (marketplace IN ('ozon', 'wb')),
    external_order_id VARCHAR(128) NOT NULL,
    status VARCHAR(32) NOT NULL, -- created | delivered | cancelled | returned
    ordered_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (marketplace, external_order_id)
);

CREATE TABLE order_items (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id UUID NOT NULL REFERENCES products(id) ON DELETE RESTRICT,
    qty INT NOT NULL CHECK (qty > 0),
    sale_price NUMERIC(12, 2) NOT NULL
);

-- 6. Связь продаж с партиями закупок (FIFO-аллокация)
CREATE TABLE fifo_allocations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_item_id UUID NOT NULL REFERENCES order_items(id) ON DELETE RESTRICT,
    batch_id UUID NOT NULL REFERENCES purchase_batches(id) ON DELETE RESTRICT,
    qty_allocated INT NOT NULL CHECK (qty_allocated > 0),
    cost_snapshot NUMERIC(12, 2) NOT NULL,
    is_reverted BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 7. Сырые события от МП (для аудита и безопасного перепрогона)
CREATE TABLE raw_marketplace_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    marketplace VARCHAR(16) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    external_event_id VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    processed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (marketplace, event_type, external_event_id)
);

-- 8. Финансовый журнал операций (Ledger) — устойчив к правкам задним числом
CREATE TABLE financial_transactions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key VARCHAR(255) UNIQUE NOT NULL, -- Уникальный ID операции МП или хэш
    marketplace VARCHAR(16) NOT NULL,
    order_id UUID REFERENCES orders(id),
    product_id UUID REFERENCES products(id),
    tx_type VARCHAR(32) NOT NULL, -- 'sale', 'return', 'commission', 'logistics', 'storage', 'ad', 'overhead'
    amount NUMERIC(12, 2) NOT NULL, -- + начисление, - удержание/расход
    accrual_date DATE NOT NULL,     -- Дата операции по отчету МП
    raw_payload JSONB,
    synced_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_fin_tx_accrual_date ON financial_transactions (accrual_date, marketplace);
```

## 4. Обоснование ключевых технических решений

### 4.1. Связь поступлений, товаров, продаж и финансовых операций (FIFO и Ledger)

- **Единый мастер-каталог (`products` + `marketplace_listings`):** Внутренний SKU является единым ключом для аналитики, а таблица листингов связывает его с разными `offer_id`, `nmId` и баркодами Ozon и Wildberries.
- **Точный партионный учет по FIFO (`purchase_batches` + `fifo_allocations`):** Себестоимость не хранится в карточке товара, так как закупочные цены меняются. При продаже система выбирает самые ранние партии с положительным остатком (`ORDER BY received_at ASC WHERE qty_remaining > 0` под блокировкой `SELECT ... FOR UPDATE`) и фиксирует списание в `fifo_allocations`. Если заказ закрывается из двух партий с разной ценой, создаются две записи аллокации — это гарантирует точную себестоимость каждой единицы товара.
- **Финансовый журнал проводок (`financial_transactions`):** Все выручки, возвраты, комиссии МП, логистика, хранение, реклама и операционные расходы фиксируются как финансовые транзакции со знаком `+` или `-`. Маржинальная прибыль рассчитывается прозрачно: `Выручка - Себестоимость (по fifo_allocations) - Комиссии и расходы (по financial_transactions)`.

---

### 4.2. Интеграция с API Ozon и Wildberries (обработка правок задним числом)

- **Паттерн Adapter + Raw Storage:** Для каждого маркетплейса используется изолированный адаптер (`OzonAdapter`, `WBAdapter`), приводящий внешние структуры к внутренним DTO. Сырые JSON-ответы предварительно сохраняются в `raw_marketplace_events`, что позволяет пересчитать аналитику без повторных запросов к API.
- **Скользящее окно синхронизации (Lookback Window):** Поскольку Ozon и WB уточняют отчеты реализации, логистику, штрафы и возвраты задним числом (в горизонте 14–30 дней), фоновые воркеры регулярно перезапрашивают данные за скользящее окно (например, последние 14–30 дней).
- **Идемпотентность и возвраты:** Каждая финансовая операция имеет уникальный `idempotency_key` (ID транзакции от МП или детерминированный хэш), что исключает дубли при повторной синхронизации. Если заказ переходит в статус `returned`, система помечает запись в `fifo_allocations` флагом `is_reverted = true`, возвращает товар обратно на остаток партии (`purchase_batches.qty_remaining`) и добавляет компенсирующую проводку возврата в `financial_transactions`.

---

### 4.3. Подключение новых модулей без переработки ядра

- **Transactional Outbox / Event Bus (Redis Streams):** Любое значимое изменение в ядре (оприходование партии, выкуп, возврат, закрытие финансового периода) публикует доменное событие в шину.
- **Точки расширения:**
  - **Управленческая аналитика и BI:** читает агрегированные витрины (`MATERIALIZED VIEW`) в PostgreSQL, не нагружая транзакционные таблицы учета.
  - **ИИ-агенты и ассистенты:** подключаются через слой read-only API или MCP-сервер к аналитическим представлениям и событиям — агент может автоматически отслеживать падение юнит-экономики по SKU после пересчета логистики МП или формировать рекомендации по закупкам при снижении остатков.
  - **Автоматизация и уведомления:** Telegram-боты и сценарии автозаказа подписываются на события шины как независимые консьюмеры без правки кода ядра.

# Задание №3. Развитие системы и эксплуатация

## 1. Интеграции

- **Автоматическое получение данных из Ozon и Wildberries:**
  - Фоновые воркеры по расписанию (Taskiq / Celery Beat + Redis) с разделением на два контура: оперативный polling заказов и остатков (раз в 15–30 минут) и ночная/ежедневная синхронизация финансовых отчетов реализации (API финансовых транзакций Ozon и отчетов о продажах по реализации WB).
  - Изолированные адаптеры (`OzonAdapter`, `WBAdapter`) с соблюдением rate limits (retry с exponential backoff и jitter при кодах `429`/`5xx`) и предварительным сохранением сырого ответа в таблицу `raw_marketplace_events` (`JSONB`).
- **Обработка повторного получения операций (идемпотентность):**
  - Каждая запись получает детерминированный `idempotency_key` (уникальный ID операции/постинга от МП или SHA-256 хэш от ключевых полей события) с ограничением `UNIQUE` в PostgreSQL.
  - Запись выполняется через `INSERT ... ON CONFLICT (idempotency_key) DO UPDATE / DO NOTHING`, что полностью исключает дублирование выручки, комиссий и повторное списание остатков по FIFO.
- **Изменение данных маркетплейса за предыдущий период (задним числом):**
  - Синхронизация запускается по **скользящему окну (Lookback Window, 14–30 дней назад)**, так как МП уточняют логистику, штрафы и выкупы после закрытия недели.
  - Для финансов используется **Ledger-подход** (неизменяемый журнал транзакций): при изменении суммы или возврате создается корректирующая проводка (дельта) либо фиксируется новая версия финансового периода с сохранением истории изменений. При возврате товара запись в `fifo_allocations` помечается как `is_reverted = true`, а остаток возвращается в `purchase_batches.qty_remaining`.
- **Контроль полноты полученных данных:**
  - Пагинация с проверкой курсоров/offset до полного исчерпания страниц, сохранение чекпоинтов (`sync_watermarks`) по каждому эндпоинту и кабинету.
  - Автоматическая **сверка контрольных сумм (Reconciliation)**: ежедневный кросс-чек агрегированных итогов в нашей БД с итоговыми сводками финансовых отчетов МП (выручка, сумма комиссий, кол-во доставленных/возвращенных позиций) + алерт в Telegram при расхождении > 0.1%.

---

## 2. Производительность (отчет формируется 40 секунд → < 2 секунд)

- **Что буду проверять в первую очередь:**
  - Сниму план выполнения медленного запроса через `EXPLAIN (ANALYZE, BUFFERS)` в PostgreSQL: проверю наличие `Seq Scan`, дорогих `Sort / HashAggregate` на диске, проблем N+1 на уровне ORM и блокировок таблиц.
  - Оценю объем данных за период, попадание горячих индексов в RAM (`shared_buffers`) и время сериализации ответа на бэкенде.
- **Технические решения для ускорения:**
  1. **Индексы и партиционирование:** добавлю составные и покрывающие (`INCLUDE`) B-tree индексы по фильтрам отчета `(accrual_date, marketplace, product_id)` для `Index Only Scan`, а при росте таблиц транзакций и событий до десятков миллионов строк внедрю декларативное `RANGE`-партиционирование по месяцам.
  2. **Предагрегация (витрины данных):** вместо пересчета FIFO и джойнов по миллионам строк «на лету» при каждом открытии страницы создам **материализованные представления (`MATERIALIZED VIEW`)** или таблицы дневных агрегатов (`daily_product_metrics`), которые инкрементально обновляются при поступлении новых данных.
  3. **Кэширование в Redis:** готовые JSON-ответы дашборда за закрытые периоды кэшируются в Redis (так как исторические закрытые месяцы меняются редко) с точечной инвалидацией при пересинхронизации.
  4. **Асинхронная выгрузка тяжелых отчетов:** для больших Excel/CSV-выгрузок за год — фоновая генерация воркером с уведомлением/скачиванием по готовности.

---

## 3. Стабильность

- **Организация тестирования изменений:**
  - Пирамида тестов: **Unit-тесты** на чистую финансовую математику, расчет FIFO (включая списание из нескольких партий и возвраты) и парсеры адаптеров Ozon/WB; **интеграционные тесты** (`pytest` + тестовая БД PostgreSQL в Docker) на API и SQL-витрины с проверкой на эталонном наборе кейсов; **E2E-smoke тест** ключевых сценариев дашборда.
- **Проверки в CI/CD (GitLab CI / GitHub Actions):**
  - Линтеры и форматтеры (`Ruff`, `ESLint`), статическая проверка типов (`Mypy`, `tsc --noEmit`), прогон всех unit- и интеграционных тестов, проверка консистентности миграций (`Alembic` upgrade/downgrade), сборка Docker-образа и сканирование зависимостей на уязвимости.
- **Обновление работающей системы и восстановление при ошибках:**
  - Деплой в Docker с **zero-downtime** (поднятие нового контейнера, проверка `/health` эндпоинта, переключение трафика в Nginx) и соблюдением обратной совместимости миграций БД (паттерн _Expand & Contract_).
  - Автоматический бэкап PostgreSQL (`pg_dump` в S3/внешнее хранилище) перед каждым релизом + возможность мгновенного отката на предыдущий тег Docker-образа (`rollback`) за 30 секунд.
- **Предотвращение некорректных финансовых показателей после обновления:**
  - **Golden Dataset (эталонный контрольный набор):** в CI прогоняется сверка расчетов на фиксированном наборе реальных исторических данных с заранее выверенными финансовыми итогами.
  - **Shadow-расчет и Post-deploy сверка:** при изменении формул себестоимости или логистики расчет сначала прогоняется в тестовом/теневом режиме с diff-отчетом изменений по KPI, а в продакшене работают автоматические инварианты (например: `выручка - себестоимость - расходы == прибыль`, `остатки >= 0`) с алертом в Telegram и sentry при нарушении.

---

## 4. Работа с ИИ

- **Использованные инструменты и агенты:**
  - Использовал агентский режим в IDE (**OpenCode / Cline**) в связке с **DeepSeek** (для проектирования структуры, генерации бэкенда, SQL-запросов, UI-дашборда и тестов) и локально развернутую модель **Qwen** (для быстрых точечных правок и автодополнения).
- **Как организовал работу:**
  - Работал итеративно через четкую декомпозицию: сначала сам спроектировал модель данных, границы таблиц и математику FIFO, затем передал агенту детальное ТЗ с контрактами API, эталонными контрольными цифрами для самопроверки и правилами кода, после чего агент сгенерировал каркас и сам прогнал `pytest`.
- **Какие решения принял самостоятельно:**
  - Выбор раздельной схемы хранения партий (`purchase_batches`) и таблицы списаний (`fifo_allocations`) вместо хранения цены в карточке товара; архитектура с `idempotency_key` и скользящим окном под специфику правок Ozon/WB задним числом; структура управленческого дашборда (фокус на деньгах в остатках и расшифровке FIFO по каждой продаже).
- **Какие ошибки ИИ обнаружил и исправил:**
  1. В первом варианте SQL-запроса для SQLite агент использовал функции форматирования PostgreSQL (`TO_CHAR` и `STRING_AGG`), которые упали бы в SQLite — заменил на валидный синтаксис SQLite (`GROUP_CONCAT` и приведение типов).
  2. При списании товара по FIFO агент изначально не заложил проверку на достаточность суммарного остатка до старта вставки записи в `sales` (при нехватке товара создавалась «пустая» продажа без аллокации) — добавил предварительную проверку остатков в рамках транзакции и возврат понятной ошибки HTTP 400.
  3. В UI-таблице детализации агент изначально вывел только итоговую себестоимость без расшифровки, из каких именно партий и по какой цене она сложилась — доработал вывод формулы вида `1 шт. × 800 ₽ + 1 шт. × 1000 ₽` для прозрачности проверки собственником.

---

## 5. Самостоятельная постановка задач (что не предусмотрено в ТЗ, но критично для бизнеса селлера)

1. **Возвраты, отмены и логистика покатушек (обратная логистика):**
   - На маркетплейсах (особенно WB в категории одежды/товаров с примеркой) процент выкупа часто составляет 30–70%. Даже если товар не выкупили, селлер платит за логистику до клиента и обратно. Без учета стоимости возвратной логистики и корректного возврата товара в партию FIFO реальная прибыль может оказаться отрицательной при высокой «бумажной» марже.
2. **Разделение статусов «Заказано» vs «Выкуплено / Начислено» (кассовый разрыв и метод начисления):**
   - Заказ сегодня не равен деньгам на счету: выкуп происходит через 3–14 дней, а выплата от МП — по графику раз в неделю/две. Собственнику важно разделять оперативную воронку заказов и подтвержденную прибыль по выкупленным товарам, а также контролировать кассовые разрывы перед закупкой новых партий.
3. **Накладные и постоянные расходы бизнеса (OPEX) и налоги:**
   - В модели учтены только переменные расходы МП (комиссия, логистика, реклама), но для реальной чистой прибыли необходимо закладывать: налог (УСН «Доходы» 6% или «Доходы минус расходы» 15%), стоимость хранения на складах МП, приемку, упаковку/маркировку (Честный ЗНАК), фулфилмент, брак/утилизацию, ФОТ и сервисы.
4. **Самовыкупы и корректировки/штрафы МП:**
   - Самовыкупы искажают реальную конверсию, выручку и остатки, если не помечать их отдельным типом операции (учитывая только затраты на комиссию/логистику выкупа, а не фейковую выручку). Также у WB и Ozon регулярно возникают удержания за габариты, штрафы и платная приемка, которые нужно привязывать к конкретному SKU.
5. **Мультиаккаунтность (несколько юрлиц / ИП) и управление оборотным капиталом (точка перезаказа):**
   - Селлеры почти всегда работают с нескольких ИП/кабинетов на одном МП. Кроме того, главный операционный риск бизнеса — **out-of-stock** (упущенная выручка и падение карточки в поиске из-за обнуления остатков), поэтому системе нужен расчет скорости продаж (velocity) и прогноз даты окончания партии с учетом плеча поставки от поставщика.

---

# Задание №2. Разработка работающего прототипа

Веб-прототип для селлера маркетплейсов (Ozon / Wildberries): **Python 3.11+ (FastAPI) + SQLite + чистый HTML / Tailwind CSS (CDN) + Vanilla JS + Pytest**.

Дашборд руководителя показывает в реальном времени:

- 5 KPI-карточек: чистая прибыль (и маржа %), выручка, себестоимость FIFO, расходы площадок, деньги в товарных остатках;
- агрегацию по товарам, маркетплейсам (комиссия / логистика / реклама) и остаткам;
- детализацию каждой продажи с расшифровкой списания по партиям FIFO;
- журнал поступлений;
- формы добавления поступления и продажи с мгновенным пересчётом всех цифр без перезагрузки страницы.

## Запуск (2 команды)

```bash
# 1. Установить зависимости
python3 -m pip install -r requirements.txt

# 2. Запустить сервер (из корня проекта)
python3 -m uvicorn app.main:app --reload
```

Открыть в браузере: <http://127.0.0.1:8000>

При первом старте создаётся SQLite-база `app/expim.db`, которая автоматически заполняется демо-данными и сразу проводит списание по FIFO.

## Тесты

```bash
python3 -m pytest -v
```

## Логика FIFO

1. Поступления хранятся в `purchase_batches` с полями `qty_initial` (поступило) и `qty_remaining` (осталось).
2. При продаже `apply_sale_fifo` выбирает партии нужного товара с `qty_remaining > 0` строго в порядке `ORDER BY batch_date ASC, id ASC`, уменьшает остатки и пишет каждую списанную часть в `fifo_allocations`.
3. Если остатков не хватает — возвращается HTTP 400 с понятным текстом ошибки, а транзакция откатывается.
4. Себестоимость продажи = сумма списанных `qty_allocated × unit_cost` по аллокациям.
5. Чистая прибыль = `Выручка − Себестоимость FIFO − (Комиссия + Логистика + Реклама)`.

## Схема БД

- `purchase_batches` — партии закупок (`id, batch_date, product, qty_initial, qty_remaining, unit_cost`);
- `sales` — продажи (`id, sale_date, marketplace, product, qty, unit_price, commission, logistics, ads`);
- `fifo_allocations` — списание партий (`id, sale_id, batch_id, qty_allocated, unit_cost`).

## Основной аналитический SQL-запрос (CTE)

Запрос объединяет `sales`, `fifo_allocations` и `purchase_batches` и по каждой продаже считает выручку, себестоимость FIFO, расшифровку списания по партиям, расходы площадки, чистую прибыль и маржинальность:

```sql
WITH sale_alloc AS (
    SELECT
        fa.sale_id,
        SUM(fa.qty_allocated * fa.unit_cost) AS fifo_cost,
        GROUP_CONCAT(
            fa.qty_allocated || ' шт. × ' ||
            CASE
                WHEN fa.unit_cost = CAST(fa.unit_cost AS INTEGER)
                THEN CAST(CAST(fa.unit_cost AS INTEGER) AS TEXT)
                ELSE CAST(fa.unit_cost AS TEXT)
            END ||
            ' ₽ (от ' || pb.batch_date || ')',
            ' + ' ORDER BY pb.batch_date ASC, pb.id ASC
        ) AS fifo_breakdown
    FROM fifo_allocations AS fa
    JOIN purchase_batches AS pb ON pb.id = fa.batch_id
    GROUP BY fa.sale_id
),
sale_fin AS (
    SELECT
        s.id,
        s.sale_date,
        s.marketplace,
        s.product,
        s.qty,
        s.unit_price,
        s.qty * s.unit_price AS revenue,
        COALESCE(a.fifo_cost, 0)       AS fifo_cost,
        COALESCE(a.fifo_breakdown, '') AS fifo_breakdown,
        s.commission,
        s.logistics,
        s.ads,
        s.commission + s.logistics + s.ads AS mp_expenses,
        s.qty * s.unit_price
            - COALESCE(a.fifo_cost, 0)
            - (s.commission + s.logistics + s.ads) AS net_profit
    FROM sales AS s
    LEFT JOIN sale_alloc AS a ON a.sale_id = s.id
)
SELECT
    id,
    sale_date,
    marketplace,
    product,
    qty,
    unit_price,
    revenue,
    fifo_cost,
    fifo_breakdown,
    commission,
    logistics,
    ads,
    mp_expenses,
    net_profit,
    ROUND(net_profit * 100.0 / NULLIF(revenue, 0), 2) AS margin_pct
FROM sale_fin
WHERE sale_date BETWEEN ? AND ?
ORDER BY sale_date ASC, id ASC;
```

## REST API

| Метод | Путь                                 | Описание                                                                                                              |
| ----- | ------------------------------------ | --------------------------------------------------------------------------------------------------------------------- |
| GET   | `/`                                  | Отдаёт `app/index.html`                                                                                               |
| GET   | `/api/dashboard?date_from=&date_to=` | KPI, агрегации по товарам/площадкам, остатки, продажи, поступления                                                    |
| POST  | `/api/batches`                       | Добавить поступление `{batch_date, product, qty, unit_cost}`                                                          |
| POST  | `/api/sales`                         | Добавить продажу с авторасчётом FIFO `{sale_date, marketplace, product, qty, unit_price, commission, logistics, ads}` |
| POST  | `/api/reset`                         | Сброс БД к исходным демо-данным                                                                                       |
