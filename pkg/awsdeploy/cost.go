package awsdeploy

// HoursPerMonth is the month AWS prices by: 730 hours.
const HoursPerMonth = 730

// CostLine is what one part of a setup costs to run, in US dollars an hour.
type CostLine struct {
	Name   string
	Hourly float64
}

// Monthly is the line's cost for a month.
func (c CostLine) Monthly() float64 { return c.Hourly * HoursPerMonth }

// On-demand prices in us-east-1, which the other US regions match or come
// close to. They describe the module's defaults: ARM Fargate with 0.25 vCPU
// and 512 MiB, a db.t4g.micro on 20 GB of gp3, and three secrets.
const (
	fargateVCPUHour     = 0.03238
	fargateGBHour       = 0.00356
	loadBalancerHour    = 0.0225
	publicIPv4Hour      = 0.005
	loadBalancerIPv4s   = 3
	databaseHour        = 0.016
	gp3GBMonth          = 0.115
	databaseStorageGB   = 20
	secretMonth         = 0.40
	moduleSecrets       = 3
	serverVCPUs         = 0.25
	serverMemoryGB      = 0.5
	logsAndStateMonthly = 0.50
)

// EstimateCost is what a setup with the module's defaults costs to run, by
// part. It leaves out traffic, which a trial barely makes.
func EstimateCost() []CostLine {
	return []CostLine{
		{Name: "server", Hourly: serverVCPUs*fargateVCPUHour + serverMemoryGB*fargateGBHour},
		{Name: "load balancer", Hourly: loadBalancerHour + loadBalancerIPv4s*publicIPv4Hour},
		{Name: "database", Hourly: databaseHour + databaseStorageGB*gp3GBMonth/HoursPerMonth},
		{Name: "secrets", Hourly: moduleSecrets * secretMonth / HoursPerMonth},
		{Name: "logs and state", Hourly: logsAndStateMonthly / HoursPerMonth},
	}
}

// TotalHourly adds up the lines.
func TotalHourly(lines []CostLine) float64 {
	var total float64
	for _, line := range lines {
		total += line.Hourly
	}
	return total
}
