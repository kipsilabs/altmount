-- +goose Up
ALTER TABLE import_queue ADD COLUMN archive_repair_error TEXT;

-- +goose Down
ALTER TABLE import_queue DROP COLUMN archive_repair_error;
