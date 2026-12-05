CREATE TABLE `planned_namespaces` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `database_name` varchar(255) NOT NULL,
  `database_type` varchar(50) NOT NULL,
  `environment` varchar(50) NOT NULL DEFAULT '',
  `deployment` varchar(128) NOT NULL DEFAULT '',
  `target` varchar(128) NOT NULL DEFAULT '',
  `namespace` varchar(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  `created_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `idx_route_namespace` (`database_name`,`database_type`,`environment`,`deployment`,`target`,`namespace`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
