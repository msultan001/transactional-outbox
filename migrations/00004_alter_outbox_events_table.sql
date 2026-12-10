-- +goose Up
alter table outbox_events add column published boolean default False;

-- +goose Down

alter table outbox_events drop column published;
