ALTER TABLE reservation
  ADD COLUMN confirmed_at DATETIME(6) NULL AFTER expires_at;

CREATE TABLE outbox_event (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  event_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  reservation_id BIGINT NOT NULL,
  event_type VARCHAR(48) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  payload_json JSON NOT NULL,
  status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  attempts INT NOT NULL DEFAULT 0,
  reclaim_count INT NOT NULL DEFAULT 0,
  next_attempt_at DATETIME(6) NULL,
  lease_token VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL,
  claimed_by VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
  lease_until DATETIME(6) NULL,
  last_error VARCHAR(255) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  sent_at DATETIME(6) NULL,
  UNIQUE KEY uq_outbox_event_id (event_id),
  UNIQUE KEY uq_outbox_res_event (reservation_id, event_type),
  KEY ix_outbox_pending (status, next_attempt_at, id),
  KEY ix_outbox_lease (status, lease_until, id),
  FOREIGN KEY (reservation_id) REFERENCES reservation(id),
  CHECK (status IN ('PENDING', 'CLAIMED', 'SENT', 'DEAD')),
  CHECK (attempts >= 0 AND reclaim_count >= 0),
  CHECK ((status = 'CLAIMED' AND lease_token IS NOT NULL AND lease_until IS NOT NULL AND claimed_by IS NOT NULL)
         OR (status <> 'CLAIMED' AND lease_token IS NULL AND lease_until IS NULL AND claimed_by IS NULL)),
  CHECK ((status = 'PENDING' AND next_attempt_at IS NOT NULL)
         OR (status <> 'PENDING' AND next_attempt_at IS NULL)),
  CHECK ((status = 'SENT' AND sent_at IS NOT NULL)
         OR (status <> 'SENT' AND sent_at IS NULL))
) ENGINE=InnoDB;

CREATE TABLE inbox_processed (
  consumer_group VARCHAR(48) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  event_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  processed_at DATETIME(6) NOT NULL,
  PRIMARY KEY (consumer_group, event_id)
) ENGINE=InnoDB;

CREATE TABLE user_notification (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  user_id BIGINT NOT NULL,
  reservation_id BIGINT NOT NULL,
  event_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  event_type VARCHAR(48) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  title VARCHAR(128) NOT NULL,
  body VARCHAR(512) NOT NULL,
  created_at DATETIME(6) NOT NULL,
  UNIQUE KEY uq_notification_event (event_id),
  KEY ix_notification_user_created (user_id, created_at DESC, id DESC),
  FOREIGN KEY (user_id) REFERENCES lab_member(id),
  FOREIGN KEY (reservation_id) REFERENCES reservation(id)
) ENGINE=InnoDB;
