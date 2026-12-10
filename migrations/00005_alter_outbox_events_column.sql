-- +goose Up
alter table outbox_events add column order_id uuid not null references orders(id);

-- +goose Down
alter table outbox_events drop column order_id;
