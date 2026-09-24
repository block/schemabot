package main

import (
	"fmt"
	"os"

	"github.com/block/schemabot/pkg/api"
)

func main() {
	data, err := os.ReadFile(os.Args[1])
	if err != nil {
		fmt.Println("read:", err)
		os.Exit(1)
	}
	cfg, err := api.ParseServerConfig(data)
	if err != nil {
		fmt.Println("INVALID:", err)
		os.Exit(1)
	}
	fmt.Println("valid, databases:", len(cfg.Databases))
}
