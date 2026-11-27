create table if not exists account (
    id      text primary key,
    balance int  not null
);

create table if not exists payment (
    order_id   bigint primary key,
    amount     int         not null,
    status     text        not null,   -- COMPLETED / FAILED
    via        text        not null,   -- HTTP, RABBIT или KAFKA
    reason     text,
    created_at timestamptz not null default now()
);

create table if not exists processed_event (
    event_id     text primary key,
    processed_at timestamptz not null default now()
);

insert into account(id, balance) values ('customer', 1000) on conflict do nothing;
