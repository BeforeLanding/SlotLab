-- SlotLab independent post-test / post-recovery reconciliation queries (MySQL 8.4)
-- Expected result for Queries A, B, and C on a healthy database: 0 rows.
-- Usage: set an explicit UTC cutoff in the same session before running Query D, e.g.:
--   SET @reconcile_cutoff = '2027-01-06 01:05:00.000000';

-- A. Every HELD/CONFIRMED reservation must own exact contiguous [start_slot, start_slot + n_slots - 1]
--    claims; every CANCELLED/EXPIRED reservation must have 0 claims.
SELECT r.id, r.status, r.start_slot, r.n_slots,
       COUNT(c.slot_no) AS actual_slots,
       MIN(c.slot_no) AS min_slot,
       MAX(c.slot_no) AS max_slot
FROM reservation r
LEFT JOIN slot_claim c ON c.reservation_id = r.id
GROUP BY r.id, r.status, r.start_slot, r.n_slots
HAVING (r.status IN ('HELD', 'CONFIRMED')
        AND (COUNT(c.slot_no) <> r.n_slots
             OR MIN(c.slot_no) <> r.start_slot
             OR MAX(c.slot_no) <> r.start_slot + r.n_slots - 1))
    OR (r.status IN ('CANCELLED', 'EXPIRED') AND COUNT(c.slot_no) > 0);

-- B. Cross-pool daily quota per member must never exceed 8 slots.
SELECT user_id, service_day, COUNT(*) AS used_slots
FROM slot_claim
GROUP BY user_id, service_day
HAVING COUNT(*) > 8;

-- C. Independent interval-overlap check on reservation table (does not rely on slot_claim uniqueness).
SELECT a.id AS res_a, b.id AS res_b, a.service_day, a.card_id, a.user_id
FROM reservation a
JOIN reservation b
  ON a.service_day = b.service_day
 AND a.id < b.id
 AND (a.card_id = b.card_id OR a.user_id = b.user_id)
 AND a.start_slot < b.start_slot + b.n_slots
 AND b.start_slot < a.start_slot + a.n_slots
WHERE a.status IN ('HELD', 'CONFIRMED')
  AND b.status IN ('HELD', 'CONFIRMED');

-- D. Overdue backlog & quarantined count snapshot at explicit UTC @reconcile_cutoff.
SELECT
    COUNT(*) AS overdue_held_count,
    COALESCE(SUM(CASE WHEN f.reservation_id IS NOT NULL AND f.retry_at IS NULL THEN 1 ELSE 0 END), 0) AS quarantined_count,
    MIN(r.expires_at) AS oldest_overdue_expires_at
FROM reservation r
LEFT JOIN expiry_failure f ON f.reservation_id = r.id
WHERE r.status = 'HELD'
  AND r.expires_at <= @reconcile_cutoff;
