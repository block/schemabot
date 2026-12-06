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
	// Updating is true when the setup exists already, so the run changes
	// what is there instead of creating it.
	Updating bool
	// Image says where the server's image comes from, for a person.
	Image string
	// BuildRepository is the ECR repository a build from this checkout is
	// pushed to, when create builds one.
	BuildRepository string
	ConnectsGitHub  bool
	Undo            string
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
func renderAWSPlanBox(s awsStyles, p awsCreatePlan) string {
	sign, verb := s.green.Render("+"), "Creates"
	if p.Updating {
		sign, verb = s.amber.Render("~"), "Updates "+p.Setup.Name
	}
	costs := awsdeploy.EstimateCost()
	cost := map[string]float64{}
	for _, line := range costs {
		cost[line.Name] = line.Monthly()
	}
	type row struct{ sign, name, detail, cost string }
	rows := []row{
		{sign, "SchemaBot server", "ECS Express, 0.25 vCPU, 512 MiB", monthly(cost["server"])},
		{sign, "Load balancer", "the server's public HTTPS URL", monthly(cost["load balancer"])},
		{sign, engineTitle(p.Setup.Engine) + " database", "RDS db.t4g.micro, 20 GB", monthly(cost["database"])},
		{sign, "Secrets, IAM roles", "config, database password, API token", monthly(cost["secrets"])},
		{sign, "Logs and state", "CloudWatch logs, an S3 state bucket", monthly(cost["logs and state"])},
	}
	if p.BuildRepository != "" {
		rows = append(rows, row{s.green.Render("+"), "Image repository", "ECR " + p.BuildRepository + ", kept on destroy", "<$1"})
	}
	if p.ConnectsGitHub {
		rows = append(rows, row{s.blue.Render("→"), "GitHub App", "you create it in your browser next", "free"})
	}

	var body []string
	body = append(body, "")
	for _, r := range rows {
		left := fmt.Sprintf("%s %s %s", r.sign, s.strong(s.sky).Render(padRight(r.name, 20)), s.faint.Render(r.detail))
		body = append(body, joinEnds(left, s.amber.Render(r.cost), awsPlanWidth-4))
	}
	body = append(body, "")
	total := awsdeploy.TotalHourly(costs)
	body = append(body, fmt.Sprintf("%s %s %s %s", s.faint.Render(padRight("Cost", 7)),
		s.strong(s.amber).Render(fmt.Sprintf("≈ $%.2f an hour", total)), s.faint.Render("·"),
		s.strong(s.amber).Render(fmt.Sprintf("≈ $%.0f a month", total*awsdeploy.HoursPerMonth))))
	body = append(body, s.faint.Render(padRight("", 7)+" on-demand prices, billed to this account"))
	body = append(body, s.faint.Render(padRight("Image", 7))+" "+p.Image)
	body = append(body, s.faint.Render(padRight("Undo", 7))+" "+s.pink.Render(p.Undo))
	body = append(body, "")
	return drawBox(s, verb, body, awsPlanWidth)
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

// awsConsentQuestion names the account and region, so the yes is to this
// account and not just to the plan.
func awsConsentQuestion(s awsStyles, p awsCreatePlan) string {
	verb := "Create it"
	if p.Updating {
		verb = "Update it"
	}
	account := formatAWSAccount(p.Identity.Account)
	if p.Identity.Alias != "" {
		account += " (" + p.Identity.Alias + ")"
	}
	return fmt.Sprintf("\n  %s in %s, %s?", s.bold.Render(verb), s.bold.Render(account), s.bold.Render(p.Setup.Region))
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
