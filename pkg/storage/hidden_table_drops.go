package storage

import "slices"

// RecordHiddenTableDrops attaches the command list to every namespace, as
// with the effective drop list.
func (p *Plan) RecordHiddenTableDrops(names []string) {
	if len(names) == 0 {
		return
	}
	for _, namespace := range p.Namespaces {
		namespace.DropHiddenTables = slices.Clone(names)
	}
}

// HiddenTableDrops returns the normalized one-time list stored on the plan.
func (p *Plan) HiddenTableDrops() []string {
	if p == nil {
		return nil
	}
	for _, namespace := range p.Namespaces {
		if namespace != nil && len(namespace.DropHiddenTables) != 0 {
			return namespace.DropHiddenTables
		}
	}
	return nil
}
