ALTER TABLE chat_requests
    DROP CONSTRAINT IF EXISTS chat_requests_status_check;

ALTER TABLE chat_requests
    ADD CONSTRAINT chat_requests_status_check
    CHECK (status IN ('success', 'failed', 'cache_hit'));