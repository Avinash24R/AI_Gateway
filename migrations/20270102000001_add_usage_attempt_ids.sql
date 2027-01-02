ALTER TABLE budget_reservations
    ADD COLUMN attempt_id UUID;

UPDATE budget_reservations
SET attempt_id = reservation_id
WHERE attempt_id IS NULL;

ALTER TABLE budget_reservations
    ALTER COLUMN attempt_id SET NOT NULL;

CREATE UNIQUE INDEX budget_reservations_attempt_id_idx
    ON budget_reservations (attempt_id);

ALTER TABLE usage_events
    ADD COLUMN attempt_id UUID;

UPDATE usage_events AS event
SET attempt_id = reservation.attempt_id
FROM budget_reservations AS reservation
WHERE event.reservation_id = reservation.reservation_id
  AND event.attempt_id IS NULL;

ALTER TABLE usage_events
    ALTER COLUMN attempt_id SET NOT NULL;

CREATE UNIQUE INDEX usage_events_attempt_id_idx
    ON usage_events (attempt_id);
