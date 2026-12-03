CREATE DATABASE IF NOT EXISTS `go_im`
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_0900_bin;

USE `go_im`;

CREATE TABLE IF NOT EXISTS `messages` (
  `id`           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `msg_id`       VARCHAR(64) COLLATE utf8mb4_0900_bin     NOT NULL,
  `chat_type`    VARCHAR(16)     NOT NULL DEFAULT 'single',
  `from_user_id` VARCHAR(64) COLLATE utf8mb4_0900_bin     NOT NULL,
  `to_user_id`   VARCHAR(64) COLLATE utf8mb4_0900_bin     NOT NULL,
  `group_id`     VARCHAR(64) COLLATE utf8mb4_0900_bin     NOT NULL DEFAULT '',
  `content`      TEXT            NOT NULL,
  `created_at`   DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_msg_id` (`msg_id`),
  KEY `idx_from_user` (`from_user_id`),
  KEY `idx_to_user_id` (`to_user_id`, `id`),
  KEY `idx_group_id` (`group_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS group_members (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  group_id VARCHAR(64) COLLATE utf8mb4_0900_bin NOT NULL,
  user_id VARCHAR(64) COLLATE utf8mb4_0900_bin NOT NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  UNIQUE KEY uk_group_user (group_id, user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

INSERT IGNORE INTO group_members (group_id, user_id) VALUES ('g1','alice'),('g1','bob'),('g1','charlie');
