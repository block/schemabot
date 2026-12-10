package apitypes

// HiddenTableDrop records a requested name's resolution across the plan scope.
// An empty Namespace and no Matches indicate an unmatched name.
type HiddenTableDrop struct {
	Table     string   `json:"table"`
	Namespace string   `json:"namespace,omitempty"`
	Matches   []string `json:"matches,omitempty"`
	Absent    []string `json:"absent,omitempty"`
}

// UnmatchedHiddenTables returns the requested tables absent from every member.
func (p *PlanResponse) UnmatchedHiddenTables() []string {
	var unmatched []string
	for _, drop := range p.HiddenTableDrops {
		if len(drop.Matches) == 0 {
			unmatched = append(unmatched, drop.Table)
		}
	}
	return unmatched
}

// HiddenTableDropNames returns the normalized command list the plan evaluated.
func HiddenTableDropNames(drops []HiddenTableDrop) []string {
	names := make([]string, 0, len(drops))
	for _, drop := range drops {
		names = append(names, drop.Table)
	}
	return names
}
