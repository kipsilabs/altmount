-- +goose Up
-- content_identity is the admission fingerprint of the release's whole
-- payload: SHA-256 over a canonical, order-independent list of every payload
-- file's size and ordered Usenet message-IDs. Values carry a "v2:" prefix so
-- this whole-payload scheme is distinguishable from the earlier largest-file
-- one. It is deliberately independent of the NZB path, name, URL, GUID and
-- title so the same release queued under different NZB names can be matched.
ALTER TABLE import_queue ADD COLUMN content_identity TEXT DEFAULT NULL;
CREATE INDEX idx_queue_content_identity ON import_queue(content_identity, file_size);

-- +goose Down
DROP INDEX IF EXISTS idx_queue_content_identity;
ALTER TABLE import_queue DROP COLUMN content_identity;
