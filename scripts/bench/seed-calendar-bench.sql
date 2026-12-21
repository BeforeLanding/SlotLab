-- SlotLab M4 deterministic calendar-cache benchmark fixture (MySQL 8.4)
-- Optional session override before sourcing:
--   SET @bench_day = '2027-01-06';
-- Seeds 500 enabled members, 3 four-card pools x 3 consecutive days (9 pool-day keys),
-- and baseline CONFIRMED occupancy on slots 0..1 of card x1 so calendar bitmaps are non-empty.

SET @bench_day = COALESCE(
    NULLIF(@bench_day, ''),
    DATE_FORMAT(DATE_ADD(DATE(CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '+08:00')), INTERVAL 1 DAY), '%Y-%m-%d')
);
SET @bench_day_1 = DATE_FORMAT(DATE_ADD(STR_TO_DATE(@bench_day, '%Y-%m-%d'), INTERVAL 1 DAY), '%Y-%m-%d');
SET @bench_day_2 = DATE_FORMAT(DATE_ADD(STR_TO_DATE(@bench_day, '%Y-%m-%d'), INTERVAL 2 DAY), '%Y-%m-%d');

DELETE FROM user_notification;
DELETE FROM inbox_processed;
DELETE FROM outbox_event;
DELETE FROM expiry_failure;
DELETE FROM slot_claim;
DELETE FROM reservation;
DELETE FROM card_day;
DELETE FROM pool_day;
DELETE FROM gpu_card;
DELETE FROM lab_member;

ALTER TABLE reservation AUTO_INCREMENT = 1;

INSERT INTO lab_member (id, enabled)
WITH RECURSIVE seq(n) AS (
    SELECT 1001
    UNION ALL
    SELECT n + 1 FROM seq WHERE n < 1500
)
SELECT n, TRUE FROM seq;

-- 3 pools x 4 cards each (12 cards total)
INSERT INTO gpu_card (id, pool_id) VALUES
    (11, 1), (12, 1), (13, 1), (14, 1),
    (21, 2), (22, 2), (23, 2), (24, 2),
    (31, 3), (32, 3), (33, 3), (34, 3);

-- 9 pool-day keys (3 pools x 3 service days)
INSERT INTO pool_day (pool_id, service_day) VALUES
    (1, @bench_day),   (1, @bench_day_1), (1, @bench_day_2),
    (2, @bench_day),   (2, @bench_day_1), (2, @bench_day_2),
    (3, @bench_day),   (3, @bench_day_1), (3, @bench_day_2);

INSERT INTO card_day (pool_id, card_id, service_day)
SELECT c.pool_id, c.id, pd.service_day
FROM gpu_card c
JOIN pool_day pd ON pd.pool_id = c.pool_id;

-- Seed 9 baseline CONFIRMED reservations (members 1491..1499, slots 0..1 -> 08:00..09:00 +08:00 = 00:00..01:00 UTC)
-- Uses member IDs >= 1491 outside the dynamic writer pool (1001..1400) so writers never collide with baseline rows.
INSERT INTO reservation (
    user_id, pool_id, card_id, service_day, start_slot, n_slots,
    start_at, idem_key, status, expires_at, created_at
) VALUES
    (1491, 1, 11, @bench_day,   0, 2, TIMESTAMP(@bench_day,   '00:00:00'), 'seed-p1-d0', 'CONFIRMED', DATE_SUB(TIMESTAMP(@bench_day,   '00:00:00'), INTERVAL 1 HOUR), DATE_SUB(TIMESTAMP(@bench_day,   '00:00:00'), INTERVAL 2 HOUR)),
    (1492, 1, 11, @bench_day_1, 0, 2, TIMESTAMP(@bench_day_1, '00:00:00'), 'seed-p1-d1', 'CONFIRMED', DATE_SUB(TIMESTAMP(@bench_day_1, '00:00:00'), INTERVAL 1 HOUR), DATE_SUB(TIMESTAMP(@bench_day_1, '00:00:00'), INTERVAL 2 HOUR)),
    (1493, 1, 11, @bench_day_2, 0, 2, TIMESTAMP(@bench_day_2, '00:00:00'), 'seed-p1-d2', 'CONFIRMED', DATE_SUB(TIMESTAMP(@bench_day_2, '00:00:00'), INTERVAL 1 HOUR), DATE_SUB(TIMESTAMP(@bench_day_2, '00:00:00'), INTERVAL 2 HOUR)),
    (1494, 2, 21, @bench_day,   0, 2, TIMESTAMP(@bench_day,   '00:00:00'), 'seed-p2-d0', 'CONFIRMED', DATE_SUB(TIMESTAMP(@bench_day,   '00:00:00'), INTERVAL 1 HOUR), DATE_SUB(TIMESTAMP(@bench_day,   '00:00:00'), INTERVAL 2 HOUR)),
    (1495, 2, 21, @bench_day_1, 0, 2, TIMESTAMP(@bench_day_1, '00:00:00'), 'seed-p2-d1', 'CONFIRMED', DATE_SUB(TIMESTAMP(@bench_day_1, '00:00:00'), INTERVAL 1 HOUR), DATE_SUB(TIMESTAMP(@bench_day_1, '00:00:00'), INTERVAL 2 HOUR)),
    (1496, 2, 21, @bench_day_2, 0, 2, TIMESTAMP(@bench_day_2, '00:00:00'), 'seed-p2-d2', 'CONFIRMED', DATE_SUB(TIMESTAMP(@bench_day_2, '00:00:00'), INTERVAL 1 HOUR), DATE_SUB(TIMESTAMP(@bench_day_2, '00:00:00'), INTERVAL 2 HOUR)),
    (1497, 3, 31, @bench_day,   0, 2, TIMESTAMP(@bench_day,   '00:00:00'), 'seed-p3-d0', 'CONFIRMED', DATE_SUB(TIMESTAMP(@bench_day,   '00:00:00'), INTERVAL 1 HOUR), DATE_SUB(TIMESTAMP(@bench_day,   '00:00:00'), INTERVAL 2 HOUR)),
    (1498, 3, 31, @bench_day_1, 0, 2, TIMESTAMP(@bench_day_1, '00:00:00'), 'seed-p3-d1', 'CONFIRMED', DATE_SUB(TIMESTAMP(@bench_day_1, '00:00:00'), INTERVAL 1 HOUR), DATE_SUB(TIMESTAMP(@bench_day_1, '00:00:00'), INTERVAL 2 HOUR)),
    (1499, 3, 31, @bench_day_2, 0, 2, TIMESTAMP(@bench_day_2, '00:00:00'), 'seed-p3-d2', 'CONFIRMED', DATE_SUB(TIMESTAMP(@bench_day_2, '00:00:00'), INTERVAL 1 HOUR), DATE_SUB(TIMESTAMP(@bench_day_2, '00:00:00'), INTERVAL 2 HOUR));

INSERT INTO slot_claim (card_id, service_day, slot_no, user_id, reservation_id)
SELECT r.card_id, r.service_day, s.slot_no, r.user_id, r.id
FROM reservation r
JOIN (SELECT 0 AS slot_no UNION ALL SELECT 1 AS slot_no) s;

SELECT @bench_day AS day0, @bench_day_1 AS day1, @bench_day_2 AS day2;
