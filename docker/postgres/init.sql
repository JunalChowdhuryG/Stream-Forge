-- Datos de ejemplo para pipelines/orders-daily-etl.yml
-- Viven en el esquema 'demo' para no mezclarse con las tablas que crea Flyway en 'public'.
-- Solo se ejecuta la primera vez que se crea el volumen (docker compose down -v para recrearlo).

CREATE SCHEMA IF NOT EXISTS demo;

CREATE TABLE IF NOT EXISTS demo.customers (
    id      BIGINT PRIMARY KEY,
    name    VARCHAR(100) NOT NULL,
    email   VARCHAR(150),
    country VARCHAR(2)
);

CREATE TABLE IF NOT EXISTS demo.orders (
    id           BIGINT PRIMARY KEY,
    customer_id  BIGINT NOT NULL REFERENCES demo.customers(id),
    total_amount NUMERIC(12,2) NOT NULL,
    status       VARCHAR(20)   NOT NULL,
    created_at   TIMESTAMP     NOT NULL
);

CREATE TABLE IF NOT EXISTS demo.orders_warehouse (
    id           BIGINT PRIMARY KEY,
    customer_id  BIGINT,
    total_amount NUMERIC(12,2),
    status       VARCHAR(20),
    created_at   TIMESTAMP,
    name         VARCHAR(100),
    email        VARCHAR(150),
    country      VARCHAR(2)
);

INSERT INTO demo.customers (id, name, email, country) VALUES
    (1, 'Ana Torres',   'ana@example.com',    'PE'),
    (2, 'Luis Rojas',   'luis@example.com',   'PE'),
    (3, 'Maria Quispe', 'maria@example.com',  'CL'),
    (4, 'Carlos Diaz',  'correo-invalido',    'MX'),
    (5, 'Sofia Lopez',  'sofia@example.com',  'AR')
ON CONFLICT DO NOTHING;

INSERT INTO demo.orders (id, customer_id, total_amount, status, created_at) VALUES
    (101, 1, 120.50, 'PAID',      '2026-01-15 09:10:00'),
    (102, 2,  80.00, 'PAID',      '2026-01-15 10:25:00'),
    (103, 3, 310.99, 'SHIPPED',   '2026-01-15 11:40:00'),
    (104, 4,  45.00, 'PAID',      '2026-01-15 12:05:00'),
    (105, 5, 999.00, 'CANCELLED', '2026-01-15 13:30:00'),
    (106, 1,  15.75, 'PAID',      '2026-01-15 15:00:00'),
    (107, 2,  60.00, 'PAID',      '2026-01-16 08:00:00')
ON CONFLICT DO NOTHING;