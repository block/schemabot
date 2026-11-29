CREATE TABLE `artifact_releases` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `apply_id` bigint unsigned NOT NULL,
  `apply_operation_id` bigint unsigned NOT NULL DEFAULT '0',
  `deployment` varchar(255) NOT NULL DEFAULT '',
  `outcome` varchar(50) NOT NULL,
  `status` varchar(50) NOT NULL,
  `remaining` json NOT NULL,
  `attempts` int NOT NULL DEFAULT '0',
  `last_error` text,
  `claim_token` varchar(64) DEFAULT NULL,
  `next_attempt_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `completed_at` datetime DEFAULT NULL,
  `created_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `updated_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `idx_artifact_release_operation` (`apply_id`,`apply_operation_id`),
  KEY `idx_artifact_release_status` (`status`,`next_attempt_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
