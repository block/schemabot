package commands

import (
	"bufio"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"charm.land/lipgloss/v2"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
	"github.com/block/schemabot/pkg/githubmanifest"
	"github.com/block/schemabot/pkg/ui"
)

// awsStyles are the colors the aws commands draw with. On a stream that is
// not a color terminal every style renders plain text.
type awsStyles struct {
	// ui is the shared CLI palette the styles below come from, kept for the
	// heading, which it draws whole.
	ui     termui.Styles
	bold   lipgloss.Style
	faint  lipgloss.Style
	blue   lipgloss.Style
	green  lipgloss.Style
	amber  lipgloss.Style
	red    lipgloss.Style
	border lipgloss.Style
	sky    lipgloss.Style
	violet lipgloss.Style
	pink   lipgloss.Style
}

func newAWSStyles(out io.Writer) awsStyles {
	return awsStylesFrom(termui.ForOutput(out))
}

// awsStylesFrom draws with the CLI's shared palette, so the aws screens look
// like the rest of the CLI. The aws commands print straight to the terminal
// rather than through a screen's program, so each color is reduced to the
// terminal's profile here. Without color every style is plain.
func awsStylesFrom(t termui.Styles) awsStyles {
	fit := func(st lipgloss.Style) lipgloss.Style {
		if !t.Color {
			return lipgloss.NewStyle()
		}
		if _, unset := st.GetForeground().(lipgloss.NoColor); unset {
			return st
		}
		return st.Foreground(t.Profile.Convert(st.GetForeground()))
	}
	return awsStyles{
		ui:     t,
		bold:   fit(t.Bold),
		faint:  fit(t.Muted),
		blue:   fit(t.Accent),
		green:  fit(t.Success),
		amber:  fit(t.Warning),
		red:    fit(t.Danger),
		border: fit(t.Slate),
		sky:    fit(t.Sky),
		violet: fit(t.Violet),
		pink:   fit(t.Pink),
	}
}

// strong is st in bold. Without color it stays plain, as every aws style
// does, so text printed to a file or a pipe carries no escapes.
func (s awsStyles) strong(st lipgloss.Style) lipgloss.Style {
	return st.Inherit(s.bold)
}

// awsCreatePlan is everything create shows before it asks to go ahead.
type awsCreatePlan struct {
	Identity awsIdentity
	Setup    awsSetup
	// Existing is what the setup already has when it exists, so the plan
	// shows what is there, what is missing, and what changes; nil for a new
	// setup.
	Existing *awsExisting
	// Resuming is true when the run finishes a create that failed or was
	// stopped, from the sources it started with.
	Resuming bool
	// Image says where the server's image comes from, for a person.
	Image          string
	ConnectsGitHub bool
	// GitHubApp names the App the setup runs as, by its slug, when it has
	// one already: from an earlier create, or from --github-app.
	GitHubApp string
	// GitHubAppChanges is true when --github-app names another App than
	// the one the setup runs as.
	GitHubAppChanges bool
	// NewTestRepo is the saved App a new test repository is made for, with
	// the shop sample, before anything in AWS; nil when create makes none
	// for an App it reuses.
	NewTestRepo *githubmanifest.Saved
	Undo        string
}

// awsExisting is what a setup that exists already has, as create finds it
// before it asks.
type awsExisting struct {
	// Resources are the types of the resources in the setup's Terraform
	// state, such as aws_db_instance.
	Resources map[string]bool
	// Image and ModuleSource are what the setup was last applied with.
	Image, ModuleSource string
	// Seeded is true once the shop sample was created.
	Seeded bool
	// CLIProfile is true when this CLI has the setup's profile.
	CLIProfile bool
	// GitHubApp is true when a GitHub App is connected.
	GitHubApp bool
}

// has reports whether the setup's state holds a resource of every type.
func (e *awsExisting) has(types ...string) bool {
	for _, t := range types {
		if !e.Resources[t] {
			return false
		}
	}
	return true
}

// awsPlanAction is what create does to the setup, in the word the plan box
// and the question use.
type awsPlanAction string

const (
	awsCreates awsPlanAction = "create"
	// awsFinishes makes what an existing setup is missing.
	awsFinishes awsPlanAction = "finish"
	// awsUpdates changes an existing setup that has everything.
	awsUpdates awsPlanAction = "update"
	// awsChecks runs over a setup that has everything and changes nothing.
	awsChecks awsPlanAction = "check"
)

// awsRowState is what create does to one row of the plan box.
type awsRowState int

const (
	// awsRowAdds makes it: in a new setup, or one that is missing it.
	awsRowAdds awsRowState = iota
	// awsRowThere is already set up and stays as it is.
	awsRowThere
	// awsRowChanges is set up and changes.
	awsRowChanges
	// awsRowNext happens in the browser after the apply.
	awsRowNext
)

// awsPlanRow is one line of the plan box.
type awsPlanRow struct {
	state              awsRowState
	name, detail, cost string
}

// rows are the plan box's lines: what the setup is made of, and for a setup
// that exists, the steps after the apply that it has or still needs.
func (p awsCreatePlan) rows() []awsPlanRow {
	costs := awsdeploy.EstimateCost()
	cost := map[string]float64{}
	for _, line := range costs {
		cost[line.Name] = line.Monthly()
	}
	e := p.Existing
	// The module and image a setup was last applied with tell what an
	// apply would change in it.
	moduleChanges := e != nil && e.ModuleSource != p.Setup.ModuleSource
	imageChanges := e != nil && e.Image != p.Setup.Image
	resource := func(name, detail, cost string, types ...string) awsPlanRow {
		row := awsPlanRow{state: awsRowAdds, name: name, detail: detail, cost: cost}
		switch {
		case e == nil || !e.has(types...):
		case moduleChanges:
			row.state = awsRowChanges
		default:
			row.state = awsRowThere
		}
		return row
	}
	const service = "aws_ecs_express_gateway_service"
	server := resource("SchemaBot server", "ECS Express, 0.25 vCPU, 512 MiB", monthly(cost["server"]), service)
	if server.state == awsRowThere && imageChanges {
		server.state, server.detail = awsRowChanges, "new image "+shortImage(p.Setup.Image)
	}
	rows := []awsPlanRow{
		server,
		resource("Load balancer", "the server's public HTTPS URL", monthly(cost["load balancer"]), service),
		resource(engineTitle(p.Setup.Engine)+" database", "RDS db.t4g.micro, 20 GB", monthly(cost["database"]), "aws_db_instance"),
		resource("Secrets, IAM roles", "config, database password, API token", monthly(cost["secrets"]), "aws_secretsmanager_secret", "aws_iam_role"),
		resource("Logs and state", "CloudWatch logs, an S3 state bucket", monthly(cost["logs and state"]), "aws_cloudwatch_log_group"),
	}
	if e != nil {
		step := func(done bool, name, detail string) awsPlanRow {
			if done {
				return awsPlanRow{state: awsRowThere, name: name, detail: detail}
			}
			return awsPlanRow{state: awsRowAdds, name: name, detail: detail}
		}
		rows = append(rows,
			step(e.Seeded, "Shop sample", "customers and orders to try it on"),
			step(e.CLIProfile, "CLI profile", "profile "+p.Setup.Profile+" for this CLI"),
		)
	}
	switch {
	case p.ConnectsGitHub:
		rows = append(rows, awsPlanRow{state: awsRowNext, name: "GitHub App", detail: "you create it in your browser first", cost: "free"})
	case p.GitHubApp == "":
	case p.GitHubAppChanges:
		rows = append(rows, awsPlanRow{state: awsRowChanges, name: "GitHub App", detail: p.GitHubApp + " takes over"})
	case e != nil && e.GitHubApp:
		rows = append(rows, awsPlanRow{state: awsRowThere, name: "GitHub App", detail: p.GitHubApp + ", connected"})
	default:
		rows = append(rows, awsPlanRow{state: awsRowAdds, name: "GitHub App", detail: p.GitHubApp + ", saved on this computer", cost: "free"})
	}
	switch {
	case p.NewTestRepo != nil:
		rows = append(rows, awsPlanRow{state: awsRowAdds, name: "Test repository", detail: "a new one with the shop sample", cost: "free"})
	case p.Existing == nil && p.Setup.Demo != nil:
		rows = append(rows, awsPlanRow{state: awsRowThere, name: "Test repository", detail: p.Setup.Demo.Repo})
	}
	return rows
}

// action is what create does to the setup: create it, finish what it is
// missing, update it, or check it when nothing changes.
func (p awsCreatePlan) action() awsPlanAction {
	if p.Existing == nil {
		return awsCreates
	}
	if p.Resuming {
		return awsFinishes
	}
	changes := false
	for _, row := range p.rows() {
		switch row.state {
		case awsRowAdds:
			return awsFinishes
		case awsRowChanges:
			changes = true
		case awsRowThere, awsRowNext:
		}
	}
	if changes {
		return awsUpdates
	}
	return awsChecks
}

// shortImage names an image by its tag, or by the start of its digest.
func shortImage(image string) string {
	if _, digest, ok := strings.Cut(image, "@"); ok {
		return fmt.Sprintf("%.19s", digest)
	}
	if i := strings.LastIndex(image, ":"); i > strings.LastIndex(image, "/") {
		return image[i+1:]
	}
	return image
}

// awsPlanWidth is the plan box's width inside its border, which fits an
// 80-column terminal.
const awsPlanWidth = 70

// heading is the one-line SchemaBot heading the create wizard opens with,
// reduced to the colors the output can show, as every other style here is.
func (s awsStyles) heading(task string) string {
	var b strings.Builder
	if _, err := fmt.Fprint(s.ui.Writer(&b), s.ui.Brand(task)); err != nil {
		slog.Debug("drawing the plain heading", "error", err)
		return "SchemaBot  /  " + task
	}
	return b.String()
}

// renderAWSPlan draws the account check and the plan box.
func renderAWSPlan(s awsStyles, p awsCreatePlan) string {
	var b strings.Builder
	b.WriteString("\n  " + s.heading("create on AWS") + "\n\n")

	account := s.bold.Render(formatAWSAccount(p.Identity.Account))
	if p.Identity.Alias != "" {
		account += "  " + p.Identity.Alias
	}
	check := s.green.Render("✓")
	_, _ = fmt.Fprintf(&b, "  %s %-9s %s\n", check, "Account", account)
	_, _ = fmt.Fprintf(&b, "    %-9s %s\n", "", s.faint.Render("as "+shortARN(p.Identity.ARN)))
	_, _ = fmt.Fprintf(&b, "  %s %-9s %s  %s\n", check, "Region", s.bold.Render(p.Setup.Region),
		s.faint.Render(p.Identity.RegionSource+" · --region changes it"))
	b.WriteString("\n")
	b.WriteString(renderAWSPlanBox(s, p))
	return b.String()
}

// renderAWSPlanBox draws the box of what create makes and what it costs.
// For a setup that exists, each row says whether it is already set up (✓),
// missing (+), or changes (~).
func renderAWSPlanBox(s awsStyles, p awsCreatePlan) string {
	action := p.action()
	title := map[awsPlanAction]string{
		awsCreates:  "Creates",
		awsFinishes: "Finishes " + p.Setup.Name,
		awsUpdates:  "Updates " + p.Setup.Name,
		awsChecks:   "Checks " + p.Setup.Name,
	}[action]
	rows := p.rows()
	signs := map[awsRowState]string{
		awsRowAdds:    s.green.Render("+"),
		awsRowThere:   s.green.Render("✓"),
		awsRowChanges: s.amber.Render("~"),
		awsRowNext:    s.blue.Render("→"),
	}
	var body []string
	body = append(body, "")
	seen := map[awsRowState]bool{}
	for _, r := range rows {
		seen[r.state] = true
		left := fmt.Sprintf("%s %s %s", signs[r.state], s.strong(s.sky).Render(padRight(r.name, 20)), s.faint.Render(r.detail))
		body = append(body, joinEnds(left, s.amber.Render(r.cost), awsPlanWidth-4))
	}
	if p.Existing != nil {
		var legend []string
		for _, key := range []struct {
			state awsRowState
			words string
		}{{awsRowThere, "set up"}, {awsRowAdds, "missing"}, {awsRowChanges, "changes"}} {
			if seen[key.state] {
				legend = append(legend, signs[key.state]+" "+s.faint.Render(key.words))
			}
		}
		body = append(body, "", strings.Join(legend, s.faint.Render("  ·  ")))
	}
	body = append(body, "")
	costs := awsdeploy.EstimateCost()
	total := awsdeploy.TotalHourly(costs)
	body = append(body, fmt.Sprintf("%s %s %s %s", s.faint.Render(padRight("Cost", 7)),
		s.strong(s.amber).Render(fmt.Sprintf("≈ $%.2f an hour", total)), s.faint.Render("·"),
		s.strong(s.amber).Render(fmt.Sprintf("≈ $%.0f a month", total*awsdeploy.HoursPerMonth))))
	body = append(body, s.faint.Render(padRight("", 7)+" on-demand prices, billed to this account"))
	body = append(body, s.faint.Render(padRight("Image", 7))+" "+p.Image)
	body = append(body, s.faint.Render(padRight("Undo", 7))+" "+s.pink.Render(p.Undo))
	body = append(body, "")
	return drawBox(s, title, body, awsPlanWidth)
}

// monthly writes a monthly cost the way the plan shows it.
func monthly(dollars float64) string {
	if dollars < 1 {
		return "<$1"
	}
	return fmt.Sprintf("$%.0f/mo", dollars)
}

// drawBox frames lines in a rounded border with a title in the top edge.
// width is the inside width; each line gets two columns of padding.
func drawBox(s awsStyles, title string, lines []string, width int) string {
	var b strings.Builder
	top := "╭─ " + title + " " + strings.Repeat("─", max(0, width-lipgloss.Width(title)-3)) + "╮"
	b.WriteString("  " + s.border.Render("╭─ ") + s.strong(s.blue).Render(title) + s.border.Render(strings.TrimPrefix(top, "╭─ "+title)) + "\n")
	for _, line := range lines {
		pad := max(0, width-2-lipgloss.Width(line))
		b.WriteString("  " + s.border.Render("│") + "  " + line + strings.Repeat(" ", pad) + s.border.Render("│") + "\n")
	}
	b.WriteString("  " + s.border.Render("╰"+strings.Repeat("─", width)+"╯") + "\n")
	return b.String()
}

// joinEnds puts left at the start and right at the end of width columns.
func joinEnds(left, right string, width int) string {
	gap := max(1, width-lipgloss.Width(left)-lipgloss.Width(right))
	return left + strings.Repeat(" ", gap) + right
}

func padRight(text string, width int) string {
	return text + strings.Repeat(" ", max(0, width-lipgloss.Width(text)))
}

func padLeft(text string, width int) string {
	return strings.Repeat(" ", max(0, width-lipgloss.Width(text))) + text
}

// awsConsentQuestion names the setup, the account and the region, so the
// yes is to this setup in this account and not just to the plan.
func awsConsentQuestion(s awsStyles, p awsCreatePlan) string {
	verb := map[awsPlanAction]string{awsCreates: "Create", awsFinishes: "Finish", awsUpdates: "Update", awsChecks: "Check"}[p.action()]
	account := formatAWSAccount(p.Identity.Account)
	if p.Identity.Alias != "" {
		account += " (" + p.Identity.Alias + ")"
	}
	return fmt.Sprintf("\n  %s in AWS account %s, %s?", s.bold.Render(verb+" "+p.Setup.Name), s.bold.Render(account), s.bold.Render(p.Setup.Region))
}

// confirmDefaultYes asks a yes-or-no question whose answer defaults to yes.
func confirmDefaultYes(in *os.File, out io.Writer, question string) (bool, error) {
	if !ui.IsTerminal(in) {
		return false, fmt.Errorf("no terminal to ask: %s", strings.TrimSpace(question))
	}
	_, _ = fmt.Fprintf(out, "%s [Y/n] ", question)
	answer, err := bufio.NewReader(in).ReadString('\n')
	if err != nil && answer == "" {
		return false, fmt.Errorf("read the answer: %w", err)
	}
	answer = strings.ToLower(strings.TrimSpace(answer))
	return answer == "" || answer == "y" || answer == "yes", nil
}

// spinnerFrames animate a wait too short for the step list.
var spinnerFrames = []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}

// withSpinner shows label beside a spinner while fn runs, when out is a
// terminal, and clears the line when fn returns.
func withSpinner[T any](out io.Writer, label string, fn func() (T, error)) (T, error) {
	f, ok := out.(*os.File)
	if !ok || !ui.IsTerminal(f) {
		return fn()
	}
	s := newAWSStyles(out)
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(80 * time.Millisecond)
		defer ticker.Stop()
		for i := 0; ; i++ {
			_, _ = fmt.Fprintf(out, "\r\x1b[2K  %s %s", s.blue.Render(spinnerFrames[i%len(spinnerFrames)]), s.faint.Render(label))
			select {
			case <-done:
				_, _ = fmt.Fprint(out, "\r\x1b[2K")
				return
			case <-ticker.C:
			}
		}
	}()
	result, err := fn()
	close(done)
	<-stopped
	return result, err
}

// awsUndoCommand is the destroy command for this setup.
func awsUndoCommand(f awsSetupFlags) string {
	return cliname.Name() + " aws destroy" + f.nameFlag()
}

// awsExportCommand is the command that hands over the setup's Terraform.
func awsExportCommand(f awsSetupFlags) string {
	return cliname.Name() + " aws export" + f.nameFlag()
}
