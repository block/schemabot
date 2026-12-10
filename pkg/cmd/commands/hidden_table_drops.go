package commands

import (
	"fmt"
	"strings"

	"github.com/alecthomas/kong"

	"github.com/block/schemabot/pkg/engine"
)

type hiddenTableDropList []string

func (names *hiddenTableDropList) Decode(ctx *kong.DecodeContext) error {
	if len(*names) > 0 {
		return fmt.Errorf("--drop-hidden-tables takes one comma-separated list")
	}
	var value string
	if err := ctx.Scan.PopValueInto("table names", &value); err != nil {
		return err
	}
	normalized, err := engine.NormalizeHiddenTableDrops(strings.Split(value, ","))
	*names = normalized
	return err
}
