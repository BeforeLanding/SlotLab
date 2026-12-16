CREATE TABLE lab_member (
  id BIGINT PRIMARY KEY,
  enabled BOOLEAN NOT NULL
) ENGINE=InnoDB;

CREATE TABLE gpu_card (
  id BIGINT PRIMARY KEY,
  pool_id BIGINT NOT NULL,
  UNIQUE KEY uq_pool_card (pool_id, id)
) ENGINE=InnoDB;

CREATE TABLE pool_day (
  pool_id BIGINT NOT NULL,
  service_day DATE NOT NULL,
  PRIMARY KEY (pool_id, service_day)
) ENGINE=InnoDB;

CREATE TABLE card_day (
  pool_id BIGINT NOT NULL,
  card_id BIGINT NOT NULL,
  service_day DATE NOT NULL,
  PRIMARY KEY (card_id, service_day),
  UNIQUE KEY uq_roster (pool_id, service_day, card_id),
  FOREIGN KEY (pool_id, service_day) REFERENCES pool_day(pool_id, service_day),
  FOREIGN KEY (pool_id, card_id) REFERENCES gpu_card(pool_id, id)
) ENGINE=InnoDB;

CREATE TABLE reservation (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  user_id BIGINT NOT NULL,
  pool_id BIGINT NOT NULL,
  card_id BIGINT NOT NULL,
  service_day DATE NOT NULL,
  start_slot TINYINT NOT NULL,
  n_slots TINYINT NOT NULL,
  start_at DATETIME(6) NOT NULL,
  idem_key VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  expires_at DATETIME(6) NOT NULL,
  created_at DATETIME(6) NOT NULL,
  UNIQUE KEY uq_request (user_id, idem_key),
  UNIQUE KEY uq_owner (id, user_id, card_id, service_day),
  KEY ix_due (status, expires_at, id),
  KEY ix_history (user_id, created_at, id),
  FOREIGN KEY (user_id) REFERENCES lab_member(id),
  FOREIGN KEY (pool_id, service_day, card_id)
    REFERENCES card_day(pool_id, service_day, card_id),
  CHECK (created_at < expires_at AND expires_at < start_at),
  CHECK (n_slots BETWEEN 1 AND 6 AND start_slot >= 0 AND start_slot + n_slots <= 24),
  CHECK (status IN ('HELD', 'CONFIRMED', 'CANCELLED', 'EXPIRED'))
) ENGINE=InnoDB;

CREATE TABLE slot_claim (
  card_id BIGINT NOT NULL,
  service_day DATE NOT NULL,
  slot_no TINYINT NOT NULL,
  user_id BIGINT NOT NULL,
  reservation_id BIGINT NOT NULL,
  PRIMARY KEY (card_id, service_day, slot_no),
  UNIQUE KEY uq_member_slot (user_id, service_day, slot_no),
  KEY ix_release (reservation_id, user_id, card_id, service_day),
  FOREIGN KEY (reservation_id, user_id, card_id, service_day)
    REFERENCES reservation(id, user_id, card_id, service_day),
  CHECK (slot_no BETWEEN 0 AND 23)
) ENGINE=InnoDB;
