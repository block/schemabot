package commands

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInitStorageChoices(t *testing.T) {
	for _, engine := range []string{"mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			cmd := InitCmd{Type: engine, Namespaces: []string{"app"}, SchemaDir: t.TempDir(), ReuseSchema: true}
			m := newInitWizard(&cmd, "default", io.Discard)
			m.step = 4
			m.loadField()
			require.True(t, m.integrated)
			require.Contains(t, m.contentView(), "└── schemabot (new database)")
			require.Contains(t, m.contentView(), "single database project")
			wizardKey(m, keyDown)
			require.False(t, m.integrated)
			require.Contains(t, m.contentView(), "Separate server")
			wizardKey(m, keyEnter)
			require.False(t, m.choosingStorage)
			require.Contains(t, m.contentView(), "Paste a connection string")
			m.loadField()
			wizardKey(m, keyUp)
			wizardKey(m, keyEnter)
			require.Equal(t, len(m.fields), m.step)
			require.False(t, m.confirmed)
			require.ErrorIs(t, m.copyToCommand(&cmd, &Globals{}), ErrSilent)
			require.False(t, cmd.Integrated)
			wizardKey(m, keyEnter)
			require.NoError(t, m.copyToCommand(&cmd, &Globals{}))
			require.True(t, cmd.Integrated)
			require.Empty(t, cmd.StorageDSN)
			require.True(t, cmd.ReuseSchema)
		})
	}
}
