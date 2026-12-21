-- SlotLab M3 deterministic benchmark fixture seed (MySQL 8.4)
-- Optional session override before sourcing:
--   SET @bench_day = '2027-01-06';
-- Defaults to tomorrow in Asia/Shanghai (+08:00), guaranteed within the 7-day booking window.

SET @bench_day = COALESCE(
    NULLIF(@bench_day, ''),
    DATE_FORMAT(DATE_ADD(DATE(CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '+08:00')), INTERVAL 1 DAY), '%Y-%m-%d')
);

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

-- 500 enabled members (1001..1500):
--   1001..1100 used by single-card hotspot sprint;
--   1001..1500 rotated by multi-card & mixed-length fixed-arrival workloads to avoid accidental USER_OVERLAP/quota hits.
INSERT INTO lab_member (id, enabled)
WITH RECURSIVE seq(n) AS (
    SELECT 1001
    UNION ALL
    SELECT n + 1 FROM seq WHERE n < 1500
)
SELECT n, TRUE FROM seq;

-- Pool 1: single-card hotspot pool (card 11)
-- Pool 2: 4-card primary benchmark pool (cards 21..24)
-- Pool 3: 4-card auxiliary pool (cards 31..34)
INSERT INTO gpu_card (id, pool_id) VALUES
    (11, 1),
    (21, 2), (22, 2), (23, 2), (24, 2),
    (31, 3), (32, 3), (33, 3), (34, 3);

INSERT INTO pool_day (pool_id, service_day) VALUES
    (1, @bench_day),
    (2, @bench_day),
    (3, @bench_day);

INSERT INTO card_day (pool_id, card_id, service_day) VALUES
    (1, 11, @bench_day),
    (2, 21, @bench_day), (2, 22, @bench_day), (2, 23, @bench_day), (2, 24, @bench_day),
    (3, 31, @bench_day), (3, 32, @bench_day), (3, 33, @bench_day), (3, 34, @bench_day);

SELECT @bench_day AS seeded_bench_day;
