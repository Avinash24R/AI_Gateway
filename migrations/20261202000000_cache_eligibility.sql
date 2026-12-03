-- TIRAC safe-caching policy: record how each request was classified.
ALTER TABLE chat_requests ADD COLUMN IF NOT EXISTS cache_eligibility TEXT;
