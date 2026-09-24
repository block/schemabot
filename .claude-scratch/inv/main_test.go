package inv

import (
	"fmt"
	"testing"

	"github.com/block/schemabot/pkg/lint"
	"github.com/block/spirit/pkg/table"
)

const cols = "CREATE TABLE `ecom_auto_receipt_delivery` (\n  `id` bigint NOT NULL AUTO_INCREMENT,\n  `order_id` varchar(191) NOT NULL,\n  `email_token` varchar(191) NOT NULL,\n  `fulfillment_state` tinyint(1) NOT NULL,\n  `is_seller_notification` tinyint(1) NOT NULL,\n  `delivery_state` tinyint(1) NOT NULL,\n  `created_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  `updated_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  `order_version` int NOT NULL,\n  `order_fulfillment_state` tinyint(1) NOT NULL,\n  `order_fulfillment_type` tinyint(1) NOT NULL,\n"

var current = cols + "  PRIMARY KEY (`id`),\n  UNIQUE KEY `order_id` (`order_id`,`email_token`,`fulfillment_state`,`is_seller_notification`),\n  KEY `idx_ar__created_at` (`created_at`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb3"
var desired = cols + "  `fulfillment_uid` varchar(191) NOT NULL DEFAULT '',\n  PRIMARY KEY (`id`),\n  UNIQUE KEY `order_id` (`order_id`,`email_token`,`fulfillment_state`,`is_seller_notification`,`fulfillment_uid`),\n  KEY `idx_ar__created_at` (`created_at`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb3"

func TestPlan(t *testing.T) {
	c := []table.TableSchema{{Name: "ecom_auto_receipt_delivery", Schema: current}}
	d := []table.TableSchema{{Name: "ecom_auto_receipt_delivery", Schema: desired}}
	plan, err := lint.PlanChanges(c, d, nil, lint.New().SpiritConfig())
	if err != nil { t.Fatal(err) }
	for _, ch := range plan.Changes {
		fmt.Println("DDL:", ch.Statement)
		for _, v := range ch.Violations { fmt.Printf("LINT [%v] %s: %s", v.Severity, v.Linter.Name(), v.Message); if v.Suggestion != nil { fmt.Print(" | ", *v.Suggestion) }; fmt.Println() }
	}
}
