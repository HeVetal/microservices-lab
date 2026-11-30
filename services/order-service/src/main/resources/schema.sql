create table if not exists orders (
    id         bigserial primary key,
    item       text        not null,
    qty        int         not null,
    amount     int         not null,
    mode       text        not null,   -- SYNC / RABBIT / KAFKA
    status     text        not null,   -- NEW, PENDING, CONFIRMED, REJECTED, PAYMENT_FAILED, FAILED
    note       text,
    trace_id   text,
    elapsed_ms bigint,                 -- для асинхронных: сколько заняла вся сага от создания до финального статуса
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

-- Transactional outbox: событие пишется в ту же транзакцию, что и заказ,
-- а отдельный поток потом доставляет его в брокер. Заказ и событие не могут «разъехаться».
create table if not exists outbox (
    id           bigserial primary key,
    event_id     text        not null,
    routing_key  text        not null,  -- тип события: routing key в RabbitMQ и имя топика в Kafka
    message_key  text,                  -- ключ записи Kafka (orderId): все события заказа — в одну партицию
    payload      text        not null,  -- готовый JSON события
    traceparent  text,                  -- чтобы трасса не рвалась на асинхронной доставке
    transport    text        not null default 'RABBIT',
    attempts     int         not null default 0,
    last_error   text,
    created_at   timestamptz not null default now(),
    published_at timestamptz
);

-- Идемпотентный потребитель: eventId уже обработанных событий
create table if not exists processed_event (
    event_id     text primary key,
    processed_at timestamptz not null default now()
);

-- для баз, созданных старой версией стенда
alter table outbox add column if not exists transport text not null default 'RABBIT';
alter table outbox add column if not exists message_key text;
