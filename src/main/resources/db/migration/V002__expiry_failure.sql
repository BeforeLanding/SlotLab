CREATE TABLE expiry_failure (
  reservation_id BIGINT PRIMARY KEY,
  attempts INT NOT NULL,
  retry_at DATETIME(6) NULL,
  last_code VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  FOREIGN KEY (reservation_id) REFERENCES reservation(id)
) ENGINE=InnoDB;
