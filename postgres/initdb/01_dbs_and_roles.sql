-- Выполняется ТОЛЬКО при первом старте Postgres (пустой volume pg-data).
-- Полная ре-инициализация: docker compose down -v && docker compose up -d

-- Пользователи
CREATE USER nessie   WITH PASSWORD 'nessie';               -- version store Nessie
CREATE USER airflow  WITH PASSWORD 'airflow';              -- metadata DB Airflow
CREATE USER debezium WITH REPLICATION PASSWORD 'debezium'; -- CDC-пользователь (Этап 2)

-- БД
CREATE DATABASE nessie  OWNER nessie;   -- схема version store создаёт сам Nessie при старте
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE shop;                  -- CDC-источник
