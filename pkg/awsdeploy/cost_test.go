package awsdeploy

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A setup with the module's defaults costs about seven cents an hour, which
// is what create shows before it asks to go ahead.
func TestEstimateCost(t *testing.T) {
	lines := EstimateCost()
	names := make([]string, 0, len(lines))
	for _, line := range lines {
		names = append(names, line.Name)
		assert.Positive(t, line.Hourly, line.Name)
	}
	assert.Equal(t, []string{"server", "load balancer", "database", "secrets", "logs and state"}, names)

	total := TotalHourly(lines)
	assert.InDelta(t, 0.068, total, 0.002)
	assert.InDelta(t, 50, total*HoursPerMonth, 1.5)
	assert.InDelta(t, 7.2, lines[0].Monthly(), 0.1, "0.25 vCPU and 512 MiB on ARM Fargate")
	assert.InDelta(t, 14.0, lines[2].Monthly(), 0.1, "db.t4g.micro and 20 GB of gp3")
}
