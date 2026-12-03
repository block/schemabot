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
	// serve starts SchemaBot for pull requests once GitHub is connected.
	serve initServe
}

// defaultInitGitHub connects through create-app's own command, so init and
// create-app run the same steps.
func defaultInitGitHub(in io.Reader, out io.Writer, serve initServe) initGitHub {
	return initGitHub{
		in:    bufio.NewReader(in),
		out:   out,
		serve: serve,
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

// createAppSchemaDir is create-app's default --schema-dir.
const createAppSchemaDir = "schema"

// createAppCommand is the command that connects GitHub with the schema files
// in schemaDir. It names the directory only when create-app would not find
// it on its own, quoted so the printed command pastes as is.
func createAppCommand(invocation, schemaDir string) string {
	command := invocation + " github create-app"
	if schemaDir != "" && schemaDir != createAppSchemaDir {
		command += " --schema-dir " + shellQuoteArg(schemaDir)
	}
	return command
}

// offerGitHub asks, once the schema is ready, whether to connect GitHub now,
// so a user starting from init reaches pull request plans without a second
// command. invocation is how the user ran the CLI, for the command printed
// when they decline.
func (g initGitHub) offerGitHub(ctx context.Context, schemaDir, invocation string) error {
	later := createAppCommand(invocation, schemaDir)
	saved, err := g.savedApps()
	if err != nil {
		slog.Warn("could not check for a saved GitHub App; offering to create one", "error", err)
	}
	if len(saved) > 0 {
		slog.Debug("a GitHub App is already saved; not offering another", "app", saved[0].App.Slug)
		if _, err := fmt.Fprintf(g.out, "  GitHub: the App %s is already saved in ~/.schemabot/credentials. To create another, run:\n\n    %s\n\n", saved[0].App.Slug, later); err != nil {
			return writeErr(err)
		}
		return g.offerServeWithOneApp(ctx, saved, schemaDir, invocation)
	}

	yes, err := askYesNo(ctx, g.in, g.out, "  Connect GitHub so SchemaBot plans every pull request?\n  This creates a GitHub App in your browser. [Y/n] ")
	if ctx.Err() != nil {
		slog.Debug("init was interrupted at the GitHub question", "error", ctx.Err())
		return fmt.Errorf("your schema is ready; connect GitHub any time with %s: %w", later, ctx.Err())
	}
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
	saved, err = g.savedApps()
	if err != nil {
		slog.Warn("could not read the saved GitHub Apps; not offering to start SchemaBot", "error", err)
		return nil
	}
	return g.offerServeWithOneApp(ctx, saved, schemaDir, invocation)
}

// offerServeWithOneApp offers to start SchemaBot when exactly one App is
// saved: serve uses a saved App on its own only then, and with several it
// would need the user to name one in its config first.
func (g initGitHub) offerServeWithOneApp(ctx context.Context, saved []githubmanifest.Saved, schemaDir, invocation string) error {
	if len(saved) != 1 {
		slog.Debug("not offering to start SchemaBot: serve needs exactly one saved GitHub App to use on its own", "saved_apps", len(saved))
		return nil
	}
	return g.offerServe(ctx, schemaDir, invocation)
}

// askYesNo asks prompt and reads one answer, where an empty answer means yes.
// It asks again after anything else it does not recognize, and stops waiting
// when ctx ends, so Ctrl-C does not also need Enter.
func askYesNo(ctx context.Context, in io.Reader, out io.Writer, prompt string) (bool, error) {
	// A caller that asks several questions passes one *bufio.Reader, so an
	// answer read ahead for one question is still there for the next.
	reader, ok := in.(*bufio.Reader)
	if !ok {
		reader = bufio.NewReader(in)
	}
	for {
		if _, err := fmt.Fprint(out, prompt); err != nil {
			return false, writeErr(err)
		}
		line, err := readLine(ctx, reader)
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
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

// readLine reads one line, or returns as soon as ctx ends. A read that is
// still blocked then is left behind; the command is exiting anyway.
func readLine(ctx context.Context, reader *bufio.Reader) (string, error) {
	type answer struct {
		line string
		err  error
	}
	read := make(chan answer, 1)
	go func() {
		line, err := reader.ReadString('\n')
		read <- answer{line, err}
	}()
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case a := <-read:
		return a.line, a.err
	}
}

func writeErr(err error) error {
	if err != nil {
		return fmt.Errorf("write to the terminal: %w", err)
	}
	return nil
}
