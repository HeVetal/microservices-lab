create table if not exists stock (
    item      text primary key,
    available int  not null,
    reserved  int  not null default 0
);

create table if not exists reservation (
    order_id   bigint primary key,
    item       text        not null,
    qty        int         not null,
    status     text        not null,   -- RESERVED / REJECTED / RELEASED
    via        text        not null,   -- HTTP, RABBIT или KAFKA: каким путём пришёл запрос
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);

create table if not exists processed_event (
    event_id     text primary key,
    processed_at timestamptz not null default now()
);

insert into stock(item, available) values ('racket', 10), ('balls', 50), ('shoes', 5)
on conflict do nothing;
