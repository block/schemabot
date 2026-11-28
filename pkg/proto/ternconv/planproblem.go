package ternconv

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// The status message and the PlanRefusal detail travel in response trailers,
// which proxies bound. The message keeps its first lines up to
// maxPlanRefusalMessageBytes and counts the lines it leaves out. The detail
// lists at most maxPlanRefusalProblems problems, as many as a PR comment
// renders, and cuts each field to what a caller shows. Every bound is bytes,
// cut on a rune boundary, so the trailers stay far below a proxy's header
// limit whatever the files contain.
const (
	maxPlanRefusalMessageBytes   = 4096
	maxPlanRefusalProblems       = 25
	maxPlanProblemFileBytes      = 256
	maxPlanProblemMessageBytes   = 768
	maxPlanProblemStatementBytes = 256
)

// PlanRefusalStatus is the FAILED_PRECONDITION status a data plane answers a
// refused plan with: the refusal's text as the message and, when the refusal
// names statements in the schema files, those statements as a PlanRefusal
// detail, both bounded by BoundPlanRefusal, with what they leave out counted.
// A caller that predates the detail reads the message alone, which lists the
// problems that fit.
func PlanRefusalStatus(message string, problems []engine.PlanProblem) (*status.Status, error) {
	message, listed, omitted := BoundPlanRefusal(message, problems)
	st := status.New(codes.FailedPrecondition, message)
	if len(problems) == 0 {
		return st, nil
	}
	detailed, err := st.WithDetails(&ternv1.PlanRefusal{
		Problems: planProblemsToProto(listed),
		Omitted:  clampCount(omitted),
	})
	if err != nil {
		return st, fmt.Errorf("attach %d plan problems to the refusal status: %w", len(problems), err)
	}
	return detailed, nil
}

// BoundPlanRefusal bounds a refusal for an answer that leaves the process, as
// the constants above say: the problems to the first maxPlanRefusalProblems,
// each field cut to what a caller shows, and the message to its first lines
// that fit. A message that is the problems' own text is written again from the
// problems it keeps, dropping more until it fits, so the text and the listed
// problems name the same ones. It returns how many problems it left out. A
// refusal already bounded comes back unchanged.
func BoundPlanRefusal(message string, problems []engine.PlanProblem) (string, []engine.PlanProblem, int) {
	listed := problems[:min(len(problems), maxPlanRefusalProblems)]
	bounded := make([]engine.PlanProblem, len(listed))
	for i, p := range listed {
		bounded[i] = engine.PlanProblem{
			File:      cutToBytes(p.File, maxPlanProblemFileBytes),
			Line:      int(clampLine(p.Line)),
			Message:   cutToBytes(p.Message, maxPlanProblemMessageBytes),
			Statement: cutToBytes(p.Statement, maxPlanProblemStatementBytes),
		}
	}
	if len(problems) > 0 && message == engine.PlanProblemsText(problems) {
		for n := len(bounded); n > 0; n-- {
			text := engine.PlanProblemsTextListing(bounded[:n], len(problems)-n)
			if len(text) <= maxPlanRefusalMessageBytes {
				return text, bounded[:n], len(problems) - n
			}
		}
	}
	return boundRefusalMessage(message), bounded, len(problems) - len(listed)
}

// PlanProblemsFromStatus returns the statements a refused plan's status lists
// and how many more it refused without listing them. It returns nil and 0 when
// the status carries no PlanRefusal detail, as a refusal about the target or
// one from a data plane that predates the detail does.
func PlanProblemsFromStatus(st *status.Status) ([]engine.PlanProblem, int) {
	if st == nil || st.Code() != codes.FailedPrecondition {
		return nil, 0
	}
	var problems []engine.PlanProblem
	omitted := 0
	for _, detail := range st.Details() {
		refusal, ok := detail.(*ternv1.PlanRefusal)
		if !ok {
			continue
		}
		omitted += max(int(refusal.GetOmitted()), 0)
		for _, p := range refusal.GetProblems() {
			problems = append(problems, engine.PlanProblem{
				File:      p.GetFile(),
				Line:      int(p.GetLine()),
				Message:   p.GetMessage(),
				Statement: p.GetStatement(),
			})
		}
	}
	return problems, omitted
}

func planProblemsToProto(problems []engine.PlanProblem) []*ternv1.PlanProblem {
	out := make([]*ternv1.PlanProblem, len(problems))
	for i, p := range problems {
		out[i] = &ternv1.PlanProblem{
			File:      p.File,
			Line:      clampLine(p.Line),
			Message:   p.Message,
			Statement: p.Statement,
		}
	}
	return out
}

// boundRefusalMessage returns message whole when it fits
// maxPlanRefusalMessageBytes, and otherwise its first lines that fit,
// followed by a line counting the ones left out. A refusal lists one problem
// per line, so the message is cut between problems, never inside one, unless
// its first line alone is too long.
func boundRefusalMessage(message string) string {
	if len(message) <= maxPlanRefusalMessageBytes {
		return message
	}
	const omittedLineBytes = 64
	lines := strings.Split(message, "\n")
	budget := maxPlanRefusalMessageBytes - omittedLineBytes
	kept, size := 0, 0
	for _, line := range lines {
		if size+len(line)+1 > budget {
			break
		}
		size += len(line) + 1
		kept++
	}
	keptText := strings.Join(lines[:kept], "\n")
	if kept == 0 {
		// The first line alone does not fit: keep as much of it as leaves
		// room for the count.
		keptText, kept = cutToBytes(lines[0], budget), 1
	}
	omitted := len(lines) - kept
	if omitted == 0 {
		return keptText
	}
	noun := "lines"
	if omitted == 1 {
		noun = "line"
	}
	return fmt.Sprintf("%s\n… %d more %s not shown", keptText, omitted, noun)
}

// clampLine narrows a line number to the wire's int32. A line past its range,
// or below 1, is sent as unknown.
func clampLine(line int) int32 {
	if line < 1 || line > 1<<31-1 {
		return 0
	}
	return int32(line)
}

// clampCount narrows a count to the wire's int32.
func clampCount(n int) int32 {
	return int32(min(n, 1<<31-1))
}

// cutToBytes returns s whole when it fits limit bytes, and otherwise its
// longest prefix that ends on a rune boundary and leaves room for " …", which
// marks that more followed.
func cutToBytes(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	const more = " …"
	cut := limit - len(more)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return strings.TrimRight(s[:cut], " \t\r\n") + more
}
