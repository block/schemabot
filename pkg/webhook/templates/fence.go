package templates

import (
	"math"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// minimumFenceLength is the shortest backtick run CommonMark accepts as a
// code fence.
const minimumFenceLength = 3

// CommentChromeHeadroom reserves room under GitHub's comment size cap for
// markup added to the body after rendering (the support-channel footer) plus
// margin, so an assembled comment never lands exactly at the limit. Config
// validation caps the support-channel name and URL lengths so the rendered
// footer always fits inside this reservation.
const CommentChromeHeadroom = 1024

// commentBodyLimit is the most a rendered comment body may hold: GitHub's cap
// less the headroom kept for what the poster appends.
const commentBodyLimit = GitHubIssueCommentMaxChars - CommentChromeHeadroom

// applyCommentAppendReserve is the room an apply comment leaves for the
// sections the poster appends after rendering: the rejected-command notice on
// any apply comment and, on a failed apply's summary, the recent-logs fold.
// The logs are what an operator triaging from the PR reads first, so the DDL
// yields this much to them rather than filling the comment on its own.
const applyCommentAppendReserve = 16384

// lintFitPasses bounds the passes in which the lint sections yield room. The
// first gives them their size less the overshoot. A section cut to fit keeps
// its header and its note on what it left out, which a later section cut to
// nothing still writes, so the second takes that remainder too. The last gives
// them no room at all, so no finding is ever shown in a comment whose DDL is
// cut.
const lintFitPasses = 3

// commentFitPasses bounds the render passes a comment may take to fit under
// its limit. The first pass offers the DDL every byte the limit allows and
// renders every lint finding, splitting the DDL room equally between its
// blocks. A first pass that fits but cut a block is rendered once more with
// the room split by what each block needs, so a block is never cut while
// another holds room it does not use. When the comment is over, the lint sections
// yield first, for up to lintFitPasses passes. When that still leaves the
// comment over, the DDL budget is cut by the overshoot and by the marker of
// every block the earlier pass left uncut, or, when even no DDL would fit, the
// members listings shrink to counts first, then the target plans shrink to a
// row per target, and the last pass is only a bound.
const commentFitPasses = 5 + lintFitPasses

// ddlTruncatedMarker follows a DDL block that was cut to fit the budget, so an
// operator knows the statement shown is incomplete and where to look instead.
// It is the marker for DDL whose stored plan is not known; DDL from a stored
// plan names the command that prints that plan instead (planPointer).
const ddlTruncatedMarker = "_DDL truncated to fit GitHub's comment size limit; the desired schema is in this PR's schema files._\n"

// planPointer follows a DDL block that was cut to fit the budget when the DDL
// comes from a stored plan. The schema files hold the desired schema, not the
// statements the plan would run, so a reader who needs the statements the
// comment could not show is pointed at the stored plan ref that holds them,
// described as plan ("plan", "staging plan for this target"), with notes
// saying who else runs the same DDL. The command is labelled as a CLI command
// because every other schemabot command a comment names is a PR-comment
// command, and this one is not.
func planPointer(plan string, ref storedPlanRef, notes []string) string {
	marker := "_DDL truncated to fit GitHub's comment size limit; the full " + plan + " is available from the CLI with " + ref.listCommand()
	if len(notes) > 0 {
		marker += " (" + strings.Join(notes, "; ") + ")"
	}
	return marker + "._\n"
}

// sameEnvironmentDDLNote says which environments a shared section's plan also
// stands for.
func sameEnvironmentDDLNote(environments []string) string {
	matching := make([]string, 0, len(environments))
	for _, env := range environments {
		matching = append(matching, flattenIdentifier(env))
	}
	return ui.JoinWithAnd(matching) + " " + runVerb(len(matching)) + " the same DDL"
}

// storedPlanRef names a stored plan the way the CLI reaches it: the tool name
// the deployment's operators run the CLI as, the environment the plan was made
// for, and the plan's identifier. An empty id means the DDL has no stored plan.
type storedPlanRef struct {
	cliName     string
	environment string
	id          string
}

// listCommand is the CLI command that prints the stored plan in full, scoped
// to the plan's environment so a wrapper that routes by environment reaches
// the server that stored it.
func (p storedPlanRef) listCommand() string {
	return inlineCode(cliCommand(p.cliName, "list-plans "+environmentFlag(p.environment)+" "+p.id))
}

// runVerb agrees "run" with the number of environments it follows.
func runVerb(subjects int) string {
	if subjects == 1 {
		return "runs"
	}
	return "run"
}

// fenceOverhead is the byte count of a block's fixed text beyond the two fence
// runs and the content: the info string, the newline after each fence, and the
// newline writeFencedBlock adds to content that lacks one. It is exact rather
// than an upper bound, because the fit loop cuts the DDL by the overshoot
// measured against what the budget was charged, and a block charged more than
// it wrote would let the next pass overshoot by the difference.
func fenceOverhead(info, content string) int {
	overhead := len(info) + len("\n") + len("\n")
	if content != "" && !strings.HasSuffix(content, "\n") {
		overhead += len("\n")
	}
	return overhead
}

// ddlBlockBudget shares one comment's DDL budget across the blocks the comment
// renders. Each block may use an equal share of what remains, so a short
// statement leaves its unused share to the blocks after it, while no sequence
// of long statements can carry the comment past the budget. A block rendered
// beyond the count the budget was opened with draws on whatever remains.
type ddlBlockBudget struct {
	remaining  int
	blocksLeft int
	// blockedUsed is how much of maxBlockedChangesBytes the comment's Cannot
	// apply sections have listed so far.
	blockedUsed int

	// marker is what follows a block cut to fit, set by the section rendering
	// the DDL through pointAt. Empty means ddlTruncatedMarker.
	marker string
	// uncutMarkerBytes is the length of the marker each block taken so far
	// would carry, less the markers the render wrote: the room a later pass
	// must reserve so every block it cuts has room for its own section's
	// marker, and no more than that.
	uncutMarkerBytes int

	// demands is the room each block taken on this pass needs to render
	// whole, in the order the blocks were taken. knownDemands is what the
	// previous pass recorded: with it, take splits the room so a block that
	// needs less than an equal share leaves the rest to the blocks before it
	// as well as after it. Empty on a comment's first pass.
	demands      []int
	knownDemands []int
	// cut reports whether a block was cut on this pass.
	cut bool

	// sharedBy lists the environments a section rendered once on behalf of
	// several is shared by, the first being the one whose plan it renders, so
	// a pointer marker in it says whose stored plan it names. Empty outside
	// such a section.
	sharedBy []string

	// scope qualifies the plan a pointer marker names when the DDL is one
	// target group's plan rather than the whole plan, so the reader knows
	// the stored plan holds only those targets' statements. Empty otherwise.
	scope string
	// groupNote follows the command in a pointer marker under a target group
	// of several members, whose stored plan is its first member's, saying the
	// rest of the group runs the same DDL. Empty otherwise.
	groupNote string

	// countsMembersOnly makes a table's member listing keep its heading, which
	// counts every member by state, and leave out the line per member. It is
	// set on a pass after the rest of the comment alone ran past the limit:
	// the per-member lines are the part of it that grows with the apply.
	countsMembersOnly bool

	// listsTargetsOnly makes a rollout's target plans render as one table
	// row per target, naming its schemas, what its plan changes, and the
	// stored plan that holds its DDL, in place of a section per target
	// group. It is set on a pass after the comment ran past the limit with
	// no DDL and members counted: the sections the target groups write
	// around their DDL are then the part of the comment that grows with the
	// rollout, and a target whose schemas no other target shares is a group
	// of its own.
	listsTargetsOnly bool

	// lintCapped limits the comment's lint sections to lintRoom bytes between
	// them. It is set on a pass after a comment rendered with every finding
	// ran past the limit: findings are advice, and they yield their room to
	// the DDL the apply runs. Each section may use an equal share of what
	// remains, as each DDL block may, so a section that needs less leaves the
	// rest to the sections after it, and every environment keeps findings.
	lintCapped       bool
	lintRoom         int
	lintSectionsLeft int
	// lintRoomGiven is the lint room the pass started with.
	lintRoomGiven int
	// lintSpent is what the lint sections rendered on this pass, and
	// lintSections how many sections rendered it.
	lintSpent    int
	lintSections int
}

// lintShare returns the room the next lint section may render into.
func (b *ddlBlockBudget) lintShare() int {
	if b.lintSectionsLeft <= 1 {
		return b.lintRoom
	}
	return b.lintRoom / b.lintSectionsLeft
}

// lintCanYield reports whether the comment's lint sections can give up room
// on another pass: they rendered something, they still have room to give, and
// they have not used up their passes.
func lintCanYield(budget *ddlBlockBudget, passes int) bool {
	if budget.lintSpent == 0 || passes >= lintFitPasses {
		return false
	}
	return !budget.lintCapped || budget.lintRoomGiven > 0
}

// lintRoomAfter is the room the lint sections get on the next pass of a
// comment that ran over by over bytes. After a pass that rendered every
// finding it is what they rendered, less the overshoot. After a pass that
// already limited them, it is the room that pass gave, less the overshoot: a
// section cut to nothing still writes its header and its note, so what they
// rendered can exceed the room they were given. On the last pass the lint
// sections may yield, they get no room: the DDL is cut next, and the
// statements an apply runs come before advice about them.
func lintRoomAfter(budget *ddlBlockBudget, over int, lastPass bool) int {
	if lastPass {
		return 0
	}
	if !budget.lintCapped {
		return max(budget.lintSpent-over, 0)
	}
	return max(budget.lintRoomGiven-over, 0)
}

// spendLint charges a rendered lint section against the comment's lint room.
func (b *ddlBlockBudget) spendLint(size int) {
	b.lintSpent += size
	b.lintSections++
	if b.lintCapped {
		b.lintRoom = max(b.lintRoom-size, 0)
		b.lintSectionsLeft = max(b.lintSectionsLeft-1, 0)
	}
}

// listsTargetPlans reports whether a rollout's target plans render a
// section per target group, or only a row per target.
func (b *ddlBlockBudget) listsTargetPlans() bool {
	return b == nil || !b.listsTargetsOnly
}

// listsMembers reports whether a table's member listing names its members
// one per line, or only counts them.
func (b *ddlBlockBudget) listsMembers() bool {
	return b == nil || !b.countsMembersOnly
}

// newDDLBlockBudget opens the per-comment DDL budget for a comment about to
// render the given number of DDL blocks into at most limit bytes of DDL.
// takeBlockedEntry reports whether a Cannot apply entry of size bytes still
// fits the comment's allowance for them, and spends it when it does. A nil
// budget bounds nothing.
func (b *ddlBlockBudget) takeBlockedEntry(size int) bool {
	if b == nil {
		return true
	}
	if b.blockedUsed+size > maxBlockedChangesBytes {
		return false
	}
	b.blockedUsed += size
	return true
}

func newDDLBlockBudget(blocks, limit int) *ddlBlockBudget {
	return &ddlBlockBudget{remaining: limit, blocksLeft: blocks}
}

// pointAt makes a block cut from here on name the stored plan, until the
// returned restore runs. A plan with no id means the DDL has no stored plan to
// point at, and a cut block keeps ddlTruncatedMarker. The marker is built here,
// and a block is charged the length of the same text when it is taken, so a
// cli name or environment of any length is reserved exactly.
func (b *ddlBlockBudget) pointAt(plan storedPlanRef) (restore func()) {
	previous := b.marker
	b.marker = ""
	if plan.id != "" {
		b.marker = b.pointerMarker(plan)
	}
	return func() { b.marker = previous }
}

// pointerMarker is the marker naming the stored plan, saying whose plan it is
// when the section is shared by several environments or renders a target group
// of several members.
func (b *ddlBlockBudget) pointerMarker(plan storedPlanRef) string {
	description := "plan"
	var notes []string
	if b.groupNote != "" {
		notes = append(notes, b.groupNote)
	}
	if len(b.sharedBy) > 1 {
		description = flattenIdentifier(b.sharedBy[0]) + " plan"
		notes = append(notes, sameEnvironmentDDLNote(b.sharedBy[1:]))
	}
	return planPointer(description+b.scope, plan, notes)
}

// forTargetGroup marks the DDL rendered from here on as the plan of a target
// group with the given members, naming a stored plan that covers only the
// group's targets, until the returned restore runs.
func (b *ddlBlockBudget) forTargetGroup(members []string) (restore func()) {
	return b.scopePlan(targetGroupPlanScope(members))
}

// forNamedTargets marks the DDL rendered from here on as one table's DDL on the
// targets named above it, naming the first one's stored plan, until the
// returned restore runs.
func (b *ddlBlockBudget) forNamedTargets(members []string) (restore func()) {
	// The targets are named above the DDL, so the note says so rather than
	// listing them again.
	scope, groupNote := targetGroupPlanScope(members)
	note := ""
	if groupNote != "" {
		note = "every target named above runs the same DDL"
	}
	return b.scopePlan(scope, note)
}

// forSoleTargetGroup marks the DDL rendered from here on as the plan of the
// only group of targets a deployment's reporting targets form, rendered with
// no heading naming its members, until the returned restore runs. unreported
// counts the deployment's targets that have not reported, which are not known
// to run the group's DDL.
func (b *ddlBlockBudget) forSoleTargetGroup(members []string, unreported int) (restore func()) {
	return b.scopePlan(soleTargetGroupPlanScope(members, unreported))
}

// scopePlan sets the scope and group note a pointer marker carries until the
// returned restore runs.
func (b *ddlBlockBudget) scopePlan(scope, note string) (restore func()) {
	previousScope, previousNote := b.scope, b.groupNote
	b.scope, b.groupNote = scope, note
	return func() { b.scope, b.groupNote = previousScope, previousNote }
}

// targetGroupPlanScope is how a pointer marker under a target group's DDL
// qualifies the plan it names. A group's stored plan is its first member's, so
// under a group of several the marker names that member and says the rest of
// the group runs the same DDL, rather than calling one member's plan the
// group's.
func targetGroupPlanScope(members []string) (scope, note string) {
	if len(members) <= 1 {
		return " for this target", ""
	}
	return " for " + inlineCode(members[0]), "every target in this group runs the same DDL"
}

// soleTargetGroupPlanScope is how a pointer marker qualifies the plan it names
// under a deployment whose reporting targets all run one change, where no
// heading names the group. The marker names the target whose stored plan it
// is, and says the others run the same DDL only of the targets known to: a
// target that has not reported is not known to run it.
func soleTargetGroupPlanScope(members []string, unreported int) (scope, note string) {
	if len(members) == 0 {
		return "", ""
	}
	scope = " for " + inlineCode(members[0])
	switch {
	case len(members) == 1:
		return scope, ""
	case unreported > 0:
		return scope, "every target that has reported runs the same DDL"
	default:
		return scope, "every target runs the same DDL"
	}
}

// shareAcross marks the DDL rendered from here on as one section shared by
// environments, rendered from the first one's plan, until the returned restore
// runs.
func (b *ddlBlockBudget) shareAcross(environments []string) (restore func()) {
	previous := b.sharedBy
	b.sharedBy = environments
	return func() { b.sharedBy = previous }
}

// truncationMarker is the marker a block cut now is followed by.
func (b *ddlBlockBudget) truncationMarker() string {
	if b.marker == "" {
		return ddlTruncatedMarker
	}
	return b.marker
}

// writeTruncationMarker writes the marker for a block cut to fit, releasing the
// room take reserved for it.
func (b *ddlBlockBudget) writeTruncationMarker(sb *strings.Builder) {
	marker := b.truncationMarker()
	sb.WriteString(marker)
	b.uncutMarkerBytes -= len(marker)
	b.cut = true
}

// cutWithRoomUnknown reports whether a block was cut on a pass that split the
// room equally, not knowing what the blocks after it would need: the room a
// later block left unused could have held the cut block.
func (b *ddlBlockBudget) cutWithRoomUnknown() bool {
	return b.cut && b.knownDemands == nil
}

// newUnboundedDDLBudget opens a budget no DDL can exhaust, for a render that is
// compared rather than posted. Two sections cut to fit a comment share a prefix
// wherever their statements do, so comparing the cut renders would call plans
// identical that differ only past the cut; comparing the whole renders cannot.
func newUnboundedDDLBudget(blocks int) *ddlBlockBudget {
	return newDDLBlockBudget(blocks, math.MaxInt)
}

// renderWithinCommentLimit renders a comment so its DDL takes every byte the
// rest of the comment leaves under GitHub's size cap, less reserve bytes kept
// for sections the poster appends afterwards. The first pass offers the DDL
// the whole limit, split equally between its blocks; a comment whose other
// sections fit alongside is done, unless that split cut a block, when the
// next pass splits the room by what each block needs instead. When
// the body overshoots and has lint findings, the next pass first gives the
// lint sections their size less the overshoot, leaving out findings from the
// end, so a comment whose findings can yield the room keeps all its DDL. When
// the body still overshoots, the DDL budget is cut by the overshoot plus, for every
// block not yet carrying a truncation marker, the marker its own section
// writes, so the next pass fits. When even an empty DDL budget would leave the
// body over the limit, the next pass instead lists each table's members by
// their counts alone and offers the DDL the whole limit again, and the pass
// after it cuts the DDL to whatever room that leaves. When that still leaves
// the body over, the next pass lists a rollout's targets one row each in
// place of their plans, again offering the DDL the whole limit. The render callback must
// produce the same text outside the DDL and lint sections and take the same
// blocks in the same sections on every pass: only the budget it is handed
// changes.
func renderWithinCommentLimit(blocks, reserve int, render func(*ddlBlockBudget) string) string {
	limit := commentBodyLimit - reserve
	ddlLimit := limit
	countsMembersOnly, listsTargetsOnly := false, false
	lintCapped, lintRoom, lintSections, lintPasses := false, 0, 0, 0
	var demands []int
	var body string
	for range commentFitPasses {
		budget := newDDLBlockBudget(blocks, ddlLimit)
		budget.knownDemands = demands
		budget.countsMembersOnly = countsMembersOnly
		budget.listsTargetsOnly = listsTargetsOnly
		budget.lintCapped, budget.lintRoom, budget.lintRoomGiven = lintCapped, lintRoom, lintRoom
		budget.lintSectionsLeft = lintSections
		body = render(budget)
		demands = budget.demands
		over := len(body) - limit
		if over <= 0 && budget.cutWithRoomUnknown() {
			continue
		}
		if over <= 0 {
			return body
		}
		if lintCanYield(budget, lintPasses) {
			lintRoom = lintRoomAfter(budget, over, lintPasses == lintFitPasses-1)
			lintCapped, lintSections = true, budget.lintSections
			lintPasses++
			continue
		}
		spent := ddlLimit - budget.remaining
		next := spent - over - budget.uncutMarkerBytes
		if next < 0 && !countsMembersOnly {
			countsMembersOnly, ddlLimit = true, limit
			continue
		}
		if next < 0 && !listsTargetsOnly {
			listsTargetsOnly, ddlLimit = true, limit
			continue
		}
		ddlLimit = max(next, 0)
	}
	return body
}

// take returns the share the next block may render into, given the room it
// needs to render whole; the caller reports what the block actually used
// through spend. The block's own section's marker is reserved until the block
// writes it, so a later pass that cuts the block has room for exactly that
// marker. When the previous pass recorded what every block needs, the share
// is the block's fair part of what remains; otherwise it is an equal part.
func (b *ddlBlockBudget) take(demand int) int {
	b.uncutMarkerBytes += len(b.truncationMarker())
	at := len(b.demands)
	b.demands = append(b.demands, demand)
	if at < len(b.knownDemands) {
		b.blocksLeft = max(b.blocksLeft-1, 0)
		later := b.knownDemands[at+1:]
		return fairShare(b.remaining, append([]int{demand}, later...))
	}
	if b.blocksLeft <= 1 {
		b.blocksLeft = 0
		return b.remaining
	}
	share := b.remaining / b.blocksLeft
	b.blocksLeft--
	return share
}

// fairShare returns the room the first of the blocks whose demands are given
// may take from remaining. The room is split so no block is cut while another
// holds room it does not use: every block gets its whole demand when the room
// holds them all, and otherwise each block gets its demand or one level that
// is the same for every block cut, whichever is less. The first block takes
// everything the blocks after it are not given, so room a later block will
// not use is not lost to it.
func fairShare(remaining int, demands []int) int {
	level := math.MaxInt
	room := remaining
	sorted := slices.Sorted(slices.Values(demands))
	for i, demand := range sorted {
		left := len(sorted) - i
		if demand > room/left {
			level = room / left
			break
		}
		room -= demand
	}
	later := 0
	for _, demand := range demands[1:] {
		later += min(demand, level)
	}
	return remaining - later
}

// spend charges a rendered block's size against what remains.
func (b *ddlBlockBudget) spend(size int) {
	b.remaining = max(b.remaining-size, 0)
}

// writeSQLFencedBlock writes content as a sql code block whose fence is longer
// than any backtick run inside the content, so a DDL statement that carries
// its own backtick run cannot close the block early and inject markdown into
// the surrounding comment. The closing fence always matches the opening one.
// Content that would render past the block's share of budget is cut and the
// block is followed by a visible marker naming where the rest lives.
func writeSQLFencedBlock(sb *strings.Builder, content string, budget *ddlBlockBudget) {
	writeSQLFencedBlocks(sb, []string{content}, budget)
}

// sqlBlockSeparator is the blank line between consecutive sql code blocks that
// share one section, so each block renders as its own fence.
const sqlBlockSeparator = "\n"

// writeSQLFencedBlocks writes each content as its own sql code block, the
// blocks together drawing one share of the budget: the section is charged for
// its fences and separators like any other DDL it renders, so a section split
// into blocks shows a little less DDL than it would as one block and never
// more than its share. Blocks render whole, in order, while the share holds
// them; the first block the share cannot hold is cut to the room left and
// followed by the truncation marker, and the blocks after it are left out —
// the marker says where the rest lives. When the share runs out at a block
// boundary, so that not one byte of the next block would show, the marker
// follows the last whole block directly rather than an empty fence; a share
// with no room for one byte of the first block writes the marker alone, so
// the section never renders a fence its share cannot hold.
func writeSQLFencedBlocks(sb *strings.Builder, contents []string, budget *ddlBlockBudget) {
	writeSQLFencedBlocksWithCallouts(sb, contents, nil, budget)
}

// writeSQLFencedBlocksWithCallouts writes the blocks writeSQLFencedBlocks
// does, each followed by its entry in callouts, text that renders outside the
// block. A block's callout is charged to the share with it, so a block is
// shown only with room left for its callout.
func writeSQLFencedBlocksWithCallouts(sb *strings.Builder, contents, callouts []string, budget *ddlBlockBudget) {
	share := budget.take(sectionSize(contents, callouts))
	spent := 0
	for i, content := range contents {
		var callout string
		if i < len(callouts) {
			callout = callouts[i]
		}
		room := share - spent - len(callout)
		if i > 0 {
			room -= len(sqlBlockSeparator)
		}
		content, truncated := fitSQLBlock(content, room)
		if truncated && content == "" {
			budget.writeTruncationMarker(sb)
			break
		}
		if i > 0 {
			sb.WriteString(sqlBlockSeparator)
			spent += len(sqlBlockSeparator)
		}
		spent += sqlBlockSize(content) + len(callout)
		writeFencedBlock(sb, "sql", content)
		sb.WriteString(callout)
		if truncated {
			budget.writeTruncationMarker(sb)
			break
		}
	}
	budget.spend(spent)
}

// sectionSize is the room the blocks writeSQLFencedBlocksWithCallouts writes
// for contents and callouts need to render whole: every block, its callout,
// and the separators between them.
func sectionSize(contents, callouts []string) int {
	size := 0
	for i, content := range contents {
		if i > 0 {
			size += len(sqlBlockSeparator)
		}
		size += sqlBlockSize(content)
		if i < len(callouts) {
			size += len(callouts[i])
		}
	}
	return size
}

// writeFencedBlock writes content inside a code fence carrying info as its
// info string, sized so no backtick run inside content can close it early.
func writeFencedBlock(sb *strings.Builder, info, content string) {
	fence := strings.Repeat("`", fenceLength(content))
	sb.WriteString(fence)
	sb.WriteString(info)
	sb.WriteString("\n")
	if content != "" {
		sb.WriteString(content)
		if !strings.HasSuffix(content, "\n") {
			sb.WriteString("\n")
		}
	}
	sb.WriteString(fence)
	sb.WriteString("\n")
}

// fenceLength returns the fence length that no backtick run inside content
// can match.
func fenceLength(content string) int {
	return max(maxBacktickRun(content)+1, minimumFenceLength)
}

// sqlBlockSize is the byte count of the block writeSQLFencedBlock renders for
// content: the content, both fence runs, and the fixed text around them.
func sqlBlockSize(content string) int {
	return len(content) + 2*fenceLength(content) + fenceOverhead("sql", content)
}

// fitSQLBlock returns the longest prefix of content whose rendered block fits
// within budget bytes, reporting whether anything was cut. A longer prefix
// never renders smaller — it has more bytes and its longest backtick run can
// only grow — so the fitting prefix length is found by binary search.
func fitSQLBlock(content string, budget int) (string, bool) {
	if sqlBlockSize(content) <= budget {
		return content, false
	}
	fits, tooLong := 0, len(content)
	for fits < tooLong {
		mid := (fits + tooLong + 1) / 2
		if sqlBlockSize(truncateToBytes(content, mid)) <= budget {
			fits = mid
		} else {
			tooLong = mid - 1
		}
	}
	return truncateToBytes(content, fits), true
}

// maxBacktickRun returns the length of the longest run of consecutive
// backticks in content, or zero when it has none.
func maxBacktickRun(content string) int {
	longest := 0
	current := 0
	for _, char := range content {
		if char == '`' {
			current++
			longest = max(longest, current)
		} else {
			current = 0
		}
	}
	return longest
}

// inlineCode renders an identifier the PR author chose — a table, namespace,
// keyspace, or check name — as a markdown code span the identifier cannot
// break out of. Control and format characters are removed and whitespace runs
// collapse to one space, so the name stays on one line and cannot start a
// fence or a heading of its own; the delimiter is a backtick run longer than
// any run inside the name, padded with a space on each side when the name
// contains a backtick so it never touches the delimiter. An empty name renders
// as a span holding one space rather than an unbalanced pair of backticks.
func inlineCode(name string) string {
	flat := flattenIdentifier(name)
	if flat == "" {
		// An empty span has no delimiters to balance, so a lone pair of
		// backticks would read as an unmatched run; a single space keeps the
		// span visible and closed.
		flat = " "
	}
	delimiter := strings.Repeat("`", maxBacktickRun(flat)+1)
	if strings.ContainsRune(flat, '`') {
		flat = " " + flat + " "
	}
	return delimiter + flat + delimiter
}

// flattenIdentifier keeps an identifier the PR author chose on one line:
// control and format characters are removed and whitespace runs, line breaks
// included, collapse to one space.
func flattenIdentifier(name string) string {
	return strings.Join(strings.Fields(presentation.StripControlText(name)), " ")
}

// inlineCodeCell is inlineCode for a table cell: the cell separator is
// escaped, which GFM honours inside a code span, so the name cannot split the
// row and still reads as written.
func inlineCodeCell(name string) string {
	return strings.ReplaceAll(inlineCode(name), "|", `\|`)
}

// mentionPattern matches the body of what GitHub notifies as a user or team
// mention: an @ then a login or an org/team slug. Whether a match is a mention
// also depends on what precedes it, which mentionSpans decides.
var mentionPattern = regexp.MustCompile(`@[A-Za-z0-9][A-Za-z0-9_-]*(?:/[A-Za-z0-9][A-Za-z0-9_.-]*)?`)

// mentionSpans returns the byte ranges of text that read as mentions, with
// mentions that touch merged into one range. A match is a mention when it
// starts the text, follows a character that is not part of a word, or follows
// another mention: an address such as dba@example.com names nobody, while
// @octocat@hubot names two people.
func mentionSpans(text string) [][2]int {
	var spans [][2]int
	for _, m := range mentionPattern.FindAllStringIndex(text, -1) {
		start, end := m[0], m[1]
		switch {
		case len(spans) > 0 && spans[len(spans)-1][1] == start:
			spans[len(spans)-1][1] = end
		case start == 0 || !isWordByte(text[start-1]):
			spans = append(spans, [2]int{start, end})
		}
	}
	return spans
}

func isWordByte(c byte) bool {
	return c == '_' || c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z'
}

// markdownReason renders a lint or unsafe change reason on one line of
// Markdown. Identifiers the reason quotes read as code, as ui.CodeQuoteIdentifiers
// makes them; every other character is written so it cannot start a link,
// emphasis, an HTML tag, or a mention, because the reason carries names from
// the PR author's schema that the quoting does not recognise. Text already in a
// code span is left as written, which a Markdown renderer shows literally.
func markdownReason(reason string) string {
	return mapOutsideCodeSpans(ui.CodeQuoteIdentifiers(flattenIdentifier(reason)), escapeProse)
}

// escapeProse is escapeInlineMarkdown for text that may also name a mention: a
// mention is written as inline code, which GitHub does not notify, and
// mentions that touch share one span so no backtick lands between them. An
// underscore between two letters or digits is left alone, since it cannot
// start emphasis there and names such as seen_at read as written.
func escapeProse(text string) string {
	return codeMentions(text, escapeProseWords)
}

// codeMentions writes each mention in text as inline code, and every other
// stretch through words. Mentions that touch share one span so no backtick
// lands between them.
func codeMentions(text string, words func(string) string) string {
	var b strings.Builder
	last := 0
	for _, span := range mentionSpans(text) {
		b.WriteString(words(text[last:span[0]]))
		b.WriteByte('`')
		b.WriteString(text[span[0]:span[1]])
		b.WriteByte('`')
		last = span[1]
	}
	b.WriteString(words(text[last:]))
	return b.String()
}

// codeMentionTags writes each mention in prose as an inline code element, which
// GitHub does not notify, and leaves every other character as it is. The
// element is HTML rather than a backtick span so it holds in any prose: a
// backtick the prose already carries cannot pair with a delimiter written here,
// and the element reads the same inside a table cell or a folded summary. A
// backslash before a mention would turn the element's opening bracket into
// literal text and leave the mention live, so one that is not itself escaped
// gets a second backslash, which shows the same text.
func codeMentionTags(prose string) string {
	spans := mentionSpans(prose)
	if len(spans) == 0 {
		return prose
	}
	var b strings.Builder
	last := 0
	for _, span := range spans {
		before := prose[last:span[0]]
		b.WriteString(before)
		if trailingBackslashes(before)%2 == 1 {
			b.WriteByte('\\')
		}
		b.WriteString("<code>")
		b.WriteString(prose[span[0]:span[1]])
		b.WriteString("</code>")
		last = span[1]
	}
	b.WriteString(prose[last:])
	return b.String()
}

// trailingBackslashes counts the backslashes that end text.
func trailingBackslashes(text string) int {
	return len(text) - len(strings.TrimRight(text, `\`))
}

// escapeProseWords is escapeInlineMarkdown without the escapes that change
// nothing about how the text renders: an underscore inside a word, and a less
// than sign that no HTML construct can start with, as in "<=". An ampersand is
// escaped like any other delimiter, since a character reference such as &#64;
// renders as the @ it names and GitHub notifies that mention.
func escapeProseWords(text string) string {
	runes := []rune(text)
	var b strings.Builder
	b.Grow(len(text))
	for i, r := range runes {
		var before, after rune
		if i > 0 {
			before = runes[i-1]
		}
		if i < len(runes)-1 {
			after = runes[i+1]
		}
		switch {
		case r == '_' && isWordRune(before) && isWordRune(after):
			b.WriteRune(r)
		case r == '<' && !startsHTML(after):
			b.WriteRune(r)
		default:
			b.WriteString(escapeInlineMarkdown(string(r)))
		}
	}
	return b.String()
}

func isWordRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r)
}

// startsHTML reports whether r, following a less than sign, opens an HTML tag,
// closing tag, comment, declaration or processing instruction.
func startsHTML(r rune) bool {
	return unicode.IsLetter(r) || r == '/' || r == '!' || r == '?'
}

// mapOutsideCodeSpans applies rewrite to the parts of text a Markdown renderer
// reads as prose and keeps each code span as written. A span is a backtick run
// closed by the next run of the same length before a blank line, since
// Markdown carries a span across a line break but never across a blank line;
// a run with no such closer is prose, so its backticks reach rewrite. A kept
// span begins and ends a maximal backtick run, so the prose beside it never
// does; when rewrite writes a code span of its own at that edge, a space keeps
// its delimiter apart from the kept span's, since joined they would be one
// longer run that closes neither. A backslash does not escape a backtick
// here, which suits a rewrite that doubles a backslash in prose: after the
// rewrite that backtick is no longer escaped, so the span the scanner finds is
// the one rendered.
func mapOutsideCodeSpans(text string, rewrite func(string) string) string {
	return mapCodeSpans(text, false, rewrite, func(span string) string { return span })
}

// mapCodeSpans is mapOutsideCodeSpans with a second rewrite for each code
// span, delimiters included, which is handed the span exactly as the text
// holds it.
//
// With escapedBackticks, a backslash escapes the first backtick of a run, as
// it does when the text is rendered as written, so that backtick is prose and
// the rest of the run, if any, is what opens a span. A caller whose rewrite
// doubles a backslash in prose leaves it off: after the rewrite that backtick
// is no longer escaped, so the span the scanner finds is the one rendered.
func mapCodeSpans(text string, escapedBackticks bool, rewrite, rewriteSpan func(string) string) string {
	var b strings.Builder
	proseStart := 0
	writeProse := func(prose string, spanFollows bool) {
		rewritten := rewrite(prose)
		if proseStart > 0 && strings.HasPrefix(rewritten, "`") {
			b.WriteByte(' ')
		}
		b.WriteString(rewritten)
		if spanFollows && strings.HasSuffix(rewritten, "`") {
			b.WriteByte(' ')
		}
	}
	for i := 0; i < len(text); {
		if text[i] != '`' {
			i++
			continue
		}
		spanStart := i
		for i < len(text) && text[i] == '`' {
			i++
		}
		if escapedBackticks && trailingBackslashes(text[proseStart:spanStart])%2 == 1 {
			spanStart++
			if spanStart == i {
				continue
			}
		}
		spanEnd := endOfCodeSpan(text, i, i-spanStart)
		if spanEnd < 0 {
			continue
		}
		writeProse(text[proseStart:spanStart], true)
		b.WriteString(rewriteSpan(text[spanStart:spanEnd]))
		proseStart = spanEnd
		i = spanEnd
	}
	writeProse(text[proseStart:], false)
	return b.String()
}

// endOfCodeSpan returns the index just past the first run of exactly delimiter
// backticks at or after from, or -1 when a blank line or the end of the text
// comes first.
func endOfCodeSpan(text string, from, delimiter int) int {
	for i := from; i < len(text); {
		if startsBlankLine(text, i) {
			return -1
		}
		if text[i] != '`' {
			i++
			continue
		}
		runStart := i
		for i < len(text) && text[i] == '`' {
			i++
		}
		if i-runStart == delimiter {
			return i
		}
	}
	return -1
}

// startsBlankLine reports whether text has a line break at i that is followed
// by a line holding only spaces or tabs, which ends a Markdown paragraph.
func startsBlankLine(text string, i int) bool {
	if text[i] != '\n' {
		return false
	}
	rest := strings.TrimLeft(text[i+1:], " \t")
	return rest == "" || rest[0] == '\n'
}
