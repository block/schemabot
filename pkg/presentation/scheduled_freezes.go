package presentation

import "fmt"

// ScheduledFreezesAdvice follows the heading of a plan's notice about freezes
// that have not started yet. It tells the author when to apply and which
// commands SchemaBot refuses once a freeze starts.
//
// quote marks a command up for the surface, so the PR comment and the CLI say
// the same sentences and differ only in how they quote the commands.
func ScheduledFreezesAdvice(count int, quote func(string) string) string {
	commands := fmt.Sprintf("%s, %s and %s", quote("apply"), quote("start"), quote("cutover"))
	if count > 1 {
		return fmt.Sprintf("Apply early enough for the change to finish before the first one starts. During a freeze, SchemaBot refuses the %s commands.", commands)
	}
	return fmt.Sprintf("Apply early enough for the change to finish before the freeze starts. During the freeze, SchemaBot refuses the %s commands.", commands)
}

// ScheduledFreezesHeading opens a plan's notice about freezes that have not
// started yet. The environment follows it.
func ScheduledFreezesHeading(count int) string {
	if count > 1 {
		return "Freezes are scheduled"
	}
	return "A freeze is scheduled"
}
