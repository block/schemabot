package commands

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/block/schemabot/pkg/githubmanifest"
)

// initGitHub is what init needs to offer GitHub at the end: where answers
// come from, where text goes, and how to connect.
type initGitHub struct {
	in  io.Reader
	out io.Writer
	// savedApps lists the GitHub Apps create-app saved before.
	savedApps func() ([]githubmanifest.Saved, error)
	// connect runs create-app with the schema directory init just wrote.
	connect func(ctx context.Context, schemaDir string) error
}

// defaultInitGitHub connects through create-app's own command, so init and
// create-app run the same steps.
func defaultInitGitHub(in io.Reader, out io.Writer) initGitHub {
	return initGitHub{
		in:  in,
		out: out,
		savedApps: func() ([]githubmanifest.Saved, error) {
			root, err := githubmanifest.DefaultCredentialsDir()
			if err != nil {
				return nil, err
			}
			return githubmanifest.FindSaved(root)
		},
		connect: func(ctx context.Context, schemaDir string) error {
			return (&GitHubCreateAppCmd{SchemaDir: schemaDir, out: out}).Run(ctx)
		},
	}
}

// offerGitHub asks, once the schema is ready, whether to connect GitHub now,
// so a user starting from init reaches pull request plans without a second
// command. invocation is how the user ran the CLI, for the command printed
// when they decline.
func (g initGitHub) offerGitHub(ctx context.Context, schemaDir, invocation string) error {
	later := fmt.Sprintf("%s github create-app", invocation)
	saved, err := g.savedApps()
	if err != nil {
		slog.Warn("could not check for a saved GitHub App; offering to create one", "error", err)
	}
	if len(saved) > 0 {
		slog.Debug("a GitHub App is already saved; not offering another", "app", saved[0].App.Slug)
		_, err := fmt.Fprintf(g.out, "  GitHub: the App %s is already saved. To create another, run:\n\n    %s\n\n", saved[0].App.Slug, later)
		return writeErr(err)
	}

	yes, err := askYesNo(g.in, g.out, "  Connect GitHub so SchemaBot plans every pull request? This creates a GitHub App in your browser. [Y/n] ")
	if err != nil {
		return err
	}
	if !yes {
		_, err := fmt.Fprintf(g.out, "\n  Skipped. Connect GitHub any time with:\n\n    %s\n\n", later)
		return writeErr(err)
	}
	if _, err := fmt.Fprintln(g.out); err != nil {
		return writeErr(err)
	}
	if err := g.connect(ctx, schemaDir); err != nil {
		return fmt.Errorf("your schema is ready, but connecting GitHub did not finish; run %s to try again: %w", later, err)
	}
	return nil
}

// askYesNo asks prompt and reads one answer, where an empty answer means yes.
// It asks again after anything else it does not recognize.
func askYesNo(in io.Reader, out io.Writer, prompt string) (bool, error) {
	reader := bufio.NewReader(in)
	for {
		if _, err := fmt.Fprint(out, prompt); err != nil {
			return false, writeErr(err)
		}
		line, err := reader.ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return false, fmt.Errorf("read the answer: %w", err)
		}
		switch strings.ToLower(strings.TrimSpace(line)) {
		case "", "y", "yes":
			if errors.Is(err, io.EOF) && line == "" {
				// Input closed before any answer: nobody is there to
				// agree, so do not start a browser flow.
				slog.Debug("input closed before an answer; treating it as no")
				return false, nil
			}
			return true, nil
		case "n", "no":
			return false, nil
		}
		if errors.Is(err, io.EOF) {
			return false, nil
		}
	}
}

func writeErr(err error) error {
	if err != nil {
		return fmt.Errorf("write to the terminal: %w", err)
	}
	return nil
}
