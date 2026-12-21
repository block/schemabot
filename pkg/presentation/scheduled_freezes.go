package presentation

import "fmt"

// ScheduledFreezesAdvice is the sentence pair that follows the heading of a
// plan's notice about freezes that have not started yet. It tells the author
// when to apply and what SchemaBot refuses once a freeze starts.
//
// start and cutover arrive already marked up for the surface, so the PR
// comment and the CLI say the same sentences and differ only in how they
// quote the commands.
func ScheduledFreezesAdvice(count int, start, cutover string) string {
	if count > 1 {
		return fmt.Sprintf("Apply early enough for the change to finish before the first one starts. During a freeze, SchemaBot refuses the apply and any %s or %s the change still needs.", start, cutover)
	}
	return fmt.Sprintf("Apply early enough for the change to finish before the freeze starts. During the freeze, SchemaBot refuses the apply and any %s or %s the change still needs.", start, cutover)
}

// ScheduledFreezesHeading opens a plan's notice about freezes that have not
// started yet. The environment follows it.
func ScheduledFreezesHeading(count int) string {
	if count > 1 {
		return "Freezes are scheduled"
	}
	return "A freeze is scheduled"
}
