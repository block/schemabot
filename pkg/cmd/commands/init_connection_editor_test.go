package commands

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"github.com/block/mysql"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInitAdaptivePasteOnlySavesAfterConfirmation(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("DATABASE_URL", "")
	cmd := InitCmd{Type: "mysql", Database: "shop", Runtime: "demo", Namespaces: []string{"shop"}, SchemaDir: filepath.Join(t.TempDir(), "schema")}
	m := newInitWizard(&cmd, "demo", io.Discard)
	require.Equal(t, 3, m.step)
	require.Contains(t, m.contentView(), "Paste a connection string")
	wizardKey(m, keyEnter)
	require.Equal(t, textinput.EchoPassword, m.input.EchoMode)
	secret := "mysql://demo:very-secret@localhost:3306/shop"
	m.input.SetValue(secret)
	require.NotContains(t, m.View().Content, "very-secret")
	wizardKey(m, keyEnter)
	require.True(t, m.checkingConnection)
	require.NotContains(t, m.View().Content, "very-secret")
	m.Update(initConnectionMsg{generation: m.generation})
	wizardKey(m, keyEnter) // storage choice
	wizardKey(m, keyEnter) // integrated -> review
	require.Equal(t, len(m.fields), m.step)
	require.Contains(t, m.contentView(), "unencrypted")
	require.NotContains(t, m.contentView(), "very-secret")
	require.NoDirExists(t, filepath.Join(home, ".schemabot"))
	require.ErrorIs(t, m.copyToCommand(&cmd, &Globals{}), ErrSilent)
	wizardKey(m, keyEnter)
	require.NoError(t, m.copyToCommand(&cmd, &Globals{}))
	require.True(t, strings.HasPrefix(cmd.DSN, "file:"))
	dsn, err := resolveInitConnection(cmd.DSN)
	require.NoError(t, err)
	cfg, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	require.Equal(t, "very-secret", cfg.Passwd)
	path := strings.TrimPrefix(cmd.DSN, "file:")
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	ref, err := saveInitConnection("demo", "shop", "development", "application", dsn)
	require.NoError(t, err)
	require.Equal(t, cmd.DSN, ref)
	_, err = saveInitConnection("demo", "shop", "development", "application", "different")
	require.ErrorContains(t, err, "different connection")
}

func TestInitAdaptiveDetailsAndCancellation(t *testing.T) {
	for _, engine := range []string{"mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("DATABASE_URL", "")
			m := newInitWizard(&InitCmd{Type: engine, Database: "shop"}, "default", io.Discard)
			wizardKey(m, keyDown)
			wizardKey(m, keyEnter)
			for _, value := range []string{"localhost", "1234", "shop", "demo", "secret@:/"} {
				m.input.SetValue(value)
				wizardKey(m, keyEnter)
			}
			dsn, err := m.resolveConnection(m.input.Value())
			require.NoError(t, err)
			if engine == "mysql" {
				cfg, err := mysql.ParseDSN(dsn)
				require.NoError(t, err)
				require.Equal(t, "secret@:/", cfg.Passwd)
			} else {
				cfg, err := pgx.ParseConfig(dsn)
				require.NoError(t, err)
				require.Equal(t, "secret@:/", cfg.Password)
				require.Equal(t, "shop", cfg.Database)
			}
			require.NotContains(t, m.View().Content, "secret@:/")
			wizardKey(m, keyEsc)
			require.True(t, m.cancelled)
			require.NoDirExists(t, filepath.Join(home, ".schemabot"))
		})
	}
}

func TestInitConnectionFileAndPrivateStorage(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	p := filepath.Join(t.TempDir(), "connection")
	require.NoError(t, os.WriteFile(p, []byte("root@tcp(localhost:3306)/shop\n"), 0600))
	dsn, err := resolveInitConnection("file:" + p)
	require.NoError(t, err)
	require.Equal(t, "root@tcp(localhost:3306)/shop", dsn)
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".schemabot"), 0700))
	require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(home, ".schemabot", "credentials")))
	_, err = saveInitConnection("local", "shop", "dev", "application", dsn)
	require.ErrorContains(t, err, "not a symlink")
}

func TestInitConnectionScreenStates(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	m := newInitWizard(&InitCmd{Type: "mysql", Database: "shop"}, "default", io.Discard)
	wizardKey(m, keyEnter)
	m.input.SetValue("mysql://demo:secret@127.0.0.1:13361/shop")
	wizardKey(m, keyEnter)
	checking := stripANSI(m.View().Content)
	require.Contains(t, checking, "Checking connection")
	require.NotContains(t, checking, "enter continue")
	require.NotContains(t, checking, "unencrypted")
	m.Update(initConnectionMsg{generation: m.generation, err: errors.New("the server refused the connection; check that the database is running and that the host and port are right")})
	failed := stripANSI(m.View().Content)
	require.Contains(t, failed, "The server refused the connection. Check that the database is running")
	require.Contains(t, failed, "enter retry")
	require.NotContains(t, failed, "VPN")
	require.NotContains(t, failed, "enter continue")
	require.Less(t, strings.Index(failed, "The server refused the connection"), strings.Index(failed, "enter retry"))
	wizardKey(m, keyEnter)
	require.Empty(t, m.err)
	require.True(t, m.checkingConnection)
	require.NotContains(t, stripANSI(m.View().Content), "The server refused the connection")
	m.Update(initConnectionMsg{generation: m.generation})
	connected := stripANSI(m.View().Content)
	require.Contains(t, connected, "✓ Connected")
	require.NotContains(t, connected, "enter continue")
	require.NotContains(t, connected, "retry")
	require.NotContains(t, connected, "secret")
}

func TestInitPasteBackToConnectionChoices(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	m := newInitWizard(&InitCmd{Type: "mysql", Database: "shop"}, "default", io.Discard)
	wizardKey(m, keyEnter)
	require.Equal(t, "paste", m.connectionEditor.mode)
	m.input.SetValue("mysql://demo:private-password@localhost/shop")
	require.Contains(t, stripANSI(m.View().Content), "shift+tab back")
	wizardKey(m, keyShiftTab)
	require.Equal(t, "menu", m.connectionEditor.mode)
	require.Equal(t, 3, m.step)
	require.False(t, m.cancelled)
	require.NotContains(t, m.View().Content, "private-password")
	wizardKey(m, keyDown)
	wizardKey(m, keyEnter)
	require.Equal(t, "details", m.connectionEditor.mode)
	require.Contains(t, m.View().Content, "Host")
}

func TestInitReferenceEntryCursorStartsAtEnd(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	m := newInitWizard(&InitCmd{Type: "mysql", Database: "shop"}, "default", io.Discard)
	wizardKey(m, keyDown)
	wizardKey(m, keyDown)
	wizardKey(m, keyEnter)
	require.Equal(t, "reference", m.connectionEditor.mode)
	require.Equal(t, "env:DATABASE_URL", m.input.Value())
	require.Equal(t, len([]rune(m.input.Value())), m.input.Position())
	require.NotContains(t, m.View().Content, "Choose a connection source")
	m.Update(typed("_TEST"))
	require.Equal(t, "env:DATABASE_URL_TEST", m.input.Value())
}

func TestInitConnectionAutoAdvance(t *testing.T) {
	for _, action := range []string{"advance", "back", "cancel", "edit"} {
		t.Run(action, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "root@tcp(localhost:3306)/shop")
			m := newInitWizard(&InitCmd{Type: "mysql", Database: "shop"}, "default", io.Discard)
			wizardKey(m, keyEnter)
			generation := m.generation
			_, cmd := m.Update(initConnectionMsg{generation: generation})
			require.NotNil(t, cmd)
			require.Contains(t, stripANSI(m.View().Content), "✓ Connected")
			switch action {
			case "back":
				wizardKey(m, keyShiftTab)
			case "cancel":
				wizardKey(m, keyEsc)
			case "edit":
				m.connectionChecked = false
			}
			m.Update(initConnectionAdvanceMsg{generation: generation, step: 3})
			if action == "advance" {
				require.Equal(t, 4, m.step)
				require.Contains(t, stripANSI(m.View().Content), "✓ Database connected")
				require.Equal(t, "env:DATABASE_URL", m.fields[3].value)
				require.False(t, m.confirmed)
				m.Update(initConnectionAdvanceMsg{generation: generation, step: 3})
				require.Equal(t, 4, m.step)
			} else {
				require.Equal(t, 3, m.step)
			}
		})
	}
}

// The setup wizard shows a connection failure as two sentences, the cause and
// its fix. A quoted name in the cause keeps its exact spelling, even when it
// holds the "; " that joins the two.
func TestInitConnectionFailureKeepsAQuotedName(t *testing.T) {
	for _, tc := range []struct {
		name    string
		message string
		want    string
	}{
		{
			name:    "a plain name",
			message: `database "shop" does not exist on the server; check the database name in the connection string`,
			want:    `Database "shop" does not exist on the server. Check the database name in the connection string.`,
		},
		{
			name:    "a name holding the delimiter",
			message: `database "shop; live" does not exist on the server; check the database name in the connection string`,
			want:    `Database "shop; live" does not exist on the server. Check the database name in the connection string.`,
		},
		{
			name:    "a line without a fix",
			message: "the connection check was cancelled",
			want:    "The connection check was cancelled.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, initConnectionFailure(tc.message))
		})
	}
}

// A connection string pasted into the terminal arrives as one paste rather
// than as key presses, and lands in the connection field whole.
// A paste on the connection source menu is dropped, as a typed key is: the
// menu's hidden input still holds the saved connection, so the pasted text
// must not reach it, be saved with it on shift+tab, or show up on screen.
func TestInitConnectionMenuDropsAPaste(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	m := newInitWizard(&InitCmd{Type: "mysql", Database: "shop"}, "default", io.Discard)
	require.Equal(t, 3, m.step)
	require.Equal(t, "menu", m.connectionEditor.mode)
	saved, input := m.fields[3].value, m.input.Value()
	m.Update(tea.PasteMsg{Content: "mysql://demo:menu-secret@db/shop"})
	assert.Equal(t, input, m.input.Value())
	assert.Equal(t, "menu", m.connectionEditor.mode)
	assert.NotContains(t, m.View().Content, "menu-secret")
	wizardKey(m, keyShiftTab)
	assert.Equal(t, saved, m.fields[3].value)
	assert.NotContains(t, m.fields[3].value, "menu-secret")
}

func TestInitConnectionAcceptsAPastedConnectionString(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	m := newInitWizard(&InitCmd{Type: "mysql", Database: "shop"}, "default", io.Discard)
	wizardKey(m, keyEnter)
	m.Update(tea.PasteMsg{Content: "mysql://demo:secret@127.0.0.1:13361/shop"})
	require.Equal(t, "mysql://demo:secret@127.0.0.1:13361/shop", m.input.Value())
}
