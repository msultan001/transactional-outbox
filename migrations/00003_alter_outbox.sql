-- +goose Up
alter table outbox_events drop column if exists order_id;

-- +goose Down
alter table outbox_events add column order_id uuid;
