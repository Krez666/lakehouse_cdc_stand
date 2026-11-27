-- Демо-источник для CDC (Этап 2): таблица + публикация pgoutput.
\connect shop

CREATE TABLE public.orders (
    id          BIGSERIAL PRIMARY KEY,
    customer_id BIGINT        NOT NULL,
    status      TEXT          NOT NULL DEFAULT 'NEW',
    amount      NUMERIC(12,2) NOT NULL,
    updated_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- Стартовые данные (Debezium в Этапе 2 снимет с них initial snapshot)
INSERT INTO public.orders (customer_id, status, amount) VALUES
    (101, 'NEW',        1500.00),
    (102, 'SHIPPED',     320.50),
    (103, 'CANCELLED',    75.00);

-- Debezium-пользователь: достаточно SELECT + REPLICATION (см. 01_dbs_and_roles.sql).
GRANT USAGE  ON SCHEMA public TO debezium;
GRANT SELECT ON TABLE public.orders TO debezium;

-- Публикация для plugin=pgoutput создаём заранее: в коннекторе укажем
-- publication.name=dbz_shop_pub и publication.autocreate.mode=disabled —
-- тогда права владельца БД (или суперюзер) деbezium'у не нужны.
CREATE PUBLICATION dbz_shop_pub FOR TABLE public.orders;
