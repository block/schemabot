package presentation

import "fmt"

// ScheduledFreezesAdvice follows the heading of a plan's notice about freezes
// that have not started yet. It tells the author that an apply started before
// a freeze keeps running through it, and what the commands a freeze holds need
// once it starts: --override when an override can get them through, otherwise
// nothing will, so SchemaBot refuses them.
//
// quote marks a command up for the surface, so the PR comment and the CLI say
// the same sentences and differ only in how they quote the commands.
func ScheduledFreezesAdvice(count int, offersOverride bool, quote func(string) string) string {
	commands := fmt.Sprintf("%s, %s and %s", quote("apply"), quote("start"), quote("cutover"))
	freeze, during := "the freeze", "During the freeze"
	if count > 1 {
		freeze, during = "a freeze", "During a freeze"
	}
	held := fmt.Sprintf("SchemaBot refuses the %s commands.", commands)
	if offersOverride {
		held = fmt.Sprintf("the %s commands need %s.", commands, quote("--override"))
	}
	return fmt.Sprintf("An apply that starts before %s keeps running through it. %s, %s", freeze, during, held)
}

// ScheduledFreezesHeading opens a plan's notice about freezes that have not
// started yet. The environment follows it.
func ScheduledFreezesHeading(count int) string {
	if count > 1 {
		return "Upcoming freezes"
	}
	return "Upcoming freeze"
}
