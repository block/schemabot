package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/glyph"
)

// ForkPRData names the fork a pull request comes from and the author who
// opened it, for the comments SchemaBot posts when it will not plan or apply
// such a PR on its author's behalf.
type ForkPRData struct {
	// Author is the GitHub login of the PR's author.
	Author string
	// HeadRepo is the fork's owner/name. It is empty when the fork was
	// deleted after the PR was opened.
	HeadRepo string
}

// forkRule states which PRs SchemaBot plans on its own and applies.
const forkRule = "only on a branch of this repository, or on a fork whose author is an owner, member, or collaborator."

// forkOrigin says which fork the PR comes from and that its author is not
// trusted.
func forkOrigin(data ForkPRData) string {
	fork := "a fork that has since been deleted"
	if data.HeadRepo != "" {
		fork = fmt.Sprintf("the fork `%s`", data.HeadRepo)
	}
	return fmt.Sprintf("This PR comes from %s, and @%s is not an owner, member, or collaborator of this repository.", fork, data.Author)
}

// RenderAutoPlanNotRunForFork renders the comment posted when SchemaBot does
// not plan a PR on its own because the PR comes from a fork whose author the
// repository does not trust.
func RenderAutoPlanNotRunForFork(data ForkPRData) string {
	var sb strings.Builder
	sb.WriteString("## " + glyph.Attention + " Plan Not Generated\n\n")
	sb.WriteString("Automatic plans run " + forkRule + " " + forkOrigin(data) + "\n\n")
	sb.WriteString("An owner, member, or collaborator can comment `schemabot plan` to plan this commit. Applies follow the same rule without that exception, so to apply this change, push it to a branch of this repository and open a PR from that branch.\n")
	return sb.String()
}

// RenderPlanBlockedForkPR renders the refusal of a plan command on a PR from
// a fork whose author the repository does not trust, when the commenter is
// not an owner, member, or collaborator either.
func RenderPlanBlockedForkPR(environment, requestedBy string, data ForkPRData) string {
	var sb strings.Builder
	writeEnvironmentTitle(&sb, glyph.Refused+" Plan Blocked: PR Is From a Fork", environment)
	writeRequesterOrTimestamp(&sb, requestedBy)
	sb.WriteString("\n" + forkOrigin(data) + " On such a PR, a plan runs only when an owner, member, or collaborator comments `schemabot plan`.\n\n")
	sb.WriteString("To plan this change without that, push it to a branch of this repository and open a PR from that branch.\n")
	return sb.String()
}

// RenderApplyBlockedForkPR renders the refusal of an apply command on a PR
// from a fork whose author the repository does not trust.
func RenderApplyBlockedForkPR(environment, requestedBy string, data ForkPRData) string {
	var sb strings.Builder
	writeEnvironmentTitle(&sb, glyph.Refused+" Apply Blocked: PR Is From a Fork", environment)
	writeRequesterOrTimestamp(&sb, requestedBy)
	sb.WriteString("\nApplies run " + forkRule + " " + forkOrigin(data) + "\n\n")
	sb.WriteString("Push this change to a branch of this repository, open a PR from that branch, and apply from there.\n")
	return sb.String()
}
