CREATE TABLE `driver_pools` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `server_id` varchar(255) NOT NULL,
  `drivers` int NOT NULL,
  `moves_honor_pending_drop_fence` tinyint(1) NOT NULL DEFAULT '0',
  `created_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `updated_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `idx_server_id` (`server_id`),
  KEY `idx_updated_at` (`updated_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
