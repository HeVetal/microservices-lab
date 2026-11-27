-- Один сервер PostgreSQL, но у каждого сервиса СВОЯ база (database-per-service).
-- Сервисы не ходят в чужие базы: данные между ними двигаются только через HTTP или брокер.
CREATE DATABASE orders;
CREATE DATABASE inventory;
CREATE DATABASE billing;
