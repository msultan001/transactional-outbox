-- +goose Up
create table if not exists notifications(
    id uuid primary key,
    order_id uuid not null,
    message text not null,
    created_at TIMESTAMPTZ default now()
);

create table if not exists inbox_events(
    event_id uuid primary key,
    event_type text not null,
    processed_at TIMESTAMPTZ default now()
);

-- +goose Down
drop table if exists notifications;
drop table if exists inbox_events;