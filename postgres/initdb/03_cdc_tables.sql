-- ─────────────────────────────────────────────────────────────────────────────
-- Этап 2: таблицы-источники CDC (customers, product, product_price)
-- и служебная сигнальная таблица Debezium.
--
-- Выполняется ТОЛЬКО при первом старте Postgres (пустой volume):
-- полная ре-инициализация = docker compose down -v && docker compose up -d
--
-- Подключение таблицы к CDC — четыре слоя (подробно: docs/CDC_ADD_TABLE_RUNBOOK.md):
--   1) CREATE TABLE + GRANT SELECT ... TO debezium   (этот файл)
--   2) ALTER PUBLICATION dbz_shop_pub ADD TABLE ...  (этот файл)
--   3) table.include.list в connect/register_shop_orders.json + PUT
--   4) снапшот существующих строк (пересоздание коннектора, новое имя+слот)
-- ─────────────────────────────────────────────────────────────────────────────
\connect shop

-- ══════════════════════════ customers ══════════════════════════
CREATE TABLE public.customers (
    id          BIGSERIAL PRIMARY KEY,
    customer_id BIGINT      NOT NULL,
    full_name   TEXT        NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO public.customers (customer_id, full_name) VALUES
    (106, 'Ivanov Ivan'),
    (107, 'Petrov Petr'),
    (104, 'Fedorov Fedor'),
    (105, 'ABC ABC');

GRANT SELECT ON TABLE public.customers TO debezium;
ALTER PUBLICATION dbz_shop_pub ADD TABLE public.customers;

-- ══════════════════════════ product ══════════════════════════
CREATE TABLE public.product (
    id          BIGSERIAL PRIMARY KEY,
    product_id  BIGINT      NOT NULL,
    description TEXT        NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO public.product (product_id, description) VALUES
    (101, 'Milk'),
    (102, 'Cheese'),
    (103, 'Honey'),
    (104, 'Beer');

GRANT SELECT ON TABLE public.product TO debezium;
ALTER PUBLICATION dbz_shop_pub ADD TABLE public.product;

-- ══════════════════════════ product_price ══════════════════════════
CREATE TABLE public.product_price (
    id          BIGSERIAL PRIMARY KEY,
    product_id  BIGINT        NOT NULL,
    price       NUMERIC(12,2) NOT NULL,
    is_actual   BOOL          NOT NULL,
    updated_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);

INSERT INTO public.product_price (product_id, price, is_actual) VALUES
    (101, 50.00,  true),
    (102, 100.50, true);

GRANT SELECT ON TABLE public.product_price TO debezium;
ALTER PUBLICATION dbz_shop_pub ADD TABLE public.product_price;

-- ═══════════════ orders: полный before-image ═══════════════
-- При REPLICA IDENTITY DEFAULT (дефолт) в before-событиях DELETE настоящий
-- только PK, остальные поля — нули/дефолты (видели в product_price: price=0.00,
-- epoch). FULL отдаёт всю старую строку ценой большего объёма WAL.
ALTER TABLE public.orders REPLICA IDENTITY FULL;

-- ═══════════════ Сигнальная таблица Debezium (задел) ═══════════════
-- «Почтовый ящик команд» для работающего коннектора: INSERT строки с типом
-- 'execute-snapshot' должен запускать инкрементальный снапшот указанных таблиц.
--
-- ВНИМАНИЕ: в этой сборке (Debezium 3.0.2 + PG16) сигналы не перехватываются —
-- проверены форматы shop.public.dbz_signal / public.dbz_signal и канал
-- signal.enabled.channels=source (детали: docs/CDC_HOW_IT_WORKS.md §7). Поэтому
-- signal.data.collection из конфига коннектора УДАЛЁН, и без него события этой
-- таблицы никуда не пишутся (она не входит в table.include.list).
-- Таблица оставлена как инфраструктурный задел на случай отладки/апгрейда.
CREATE TABLE public.dbz_signal (
    id   VARCHAR(36) PRIMARY KEY,
    type VARCHAR(32) NOT NULL,
    data VARCHAR(2048)
);

GRANT SELECT ON TABLE public.dbz_signal TO debezium;
ALTER PUBLICATION dbz_shop_pub ADD TABLE public.dbz_signal;
