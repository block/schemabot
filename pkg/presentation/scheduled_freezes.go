package presentation

import "fmt"

// ScheduledFreezesAdvice follows the heading of a plan's notice about freezes
// that have not started yet. It tells the author that an apply started before
// a freeze keeps running through it, and which commands SchemaBot refuses once
// a freeze starts.
//
// quote marks a command up for the surface, so the PR comment and the CLI say
// the same sentences and differ only in how they quote the commands.
func ScheduledFreezesAdvice(count int, quote func(string) string) string {
	commands := fmt.Sprintf("%s, %s and %s", quote("apply"), quote("start"), quote("cutover"))
	if count > 1 {
		return fmt.Sprintf("An apply that starts before a freeze keeps running through it. During a freeze, SchemaBot refuses the %s commands.", commands)
	}
	return fmt.Sprintf("An apply that starts before the freeze keeps running through it. During the freeze, SchemaBot refuses the %s commands.", commands)
}

// ScheduledFreezesHeading opens a plan's notice about freezes that have not
// started yet. The environment follows it.
func ScheduledFreezesHeading(count int) string {
	if count > 1 {
		return "Upcoming freezes"
	}
	return "Upcoming freeze"
}
