// Package sqlstore implements the storage interface over database/sql. It is
// the shared dialect-parameterized core behind the public per-dialect
// constructors (mysqlstore and postgresstore); every store routes
// family-varying SQL syntax, placeholder binding, and identity retrieval
// through the injected dependencies.
package sqlstore

import (
	"context"
	"database/sql"
	"log/slog"

	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/storage"
)

// Storage implements the storage.Storage interface over database/sql.
type Storage struct {
	changeEvents      *changeEventRecorder
	db                *rebindDB
	dialect           Dialect
	locks             *lockStore
	plans             *planStore
	applies           *applyStore
	tasks             *taskStore
	applyLogs         *applyLogStore
	controlRequests   *controlRequestStore
	applyComments     *applyCommentStore
	planComments      *planCommentStore
	applyOperations   *applyOperationStore
	checks            *checkStore
	settings          *settingsStore
	freezes           *freezeStore
	freezeOverrides   *freezeOverrideStore
	mergeGateRequests *mergeGateRequestStore
	webhookEvents     *webhookEventStore
	driverPools       *driverPoolStore
	artifactReleases  *artifactReleaseStore
	pendingDrops      *pendingDropStore
}

var _ storage.Storage = (*Storage)(nil)

// NewMySQL creates a MySQL storage instance.
func NewMySQL(db *sql.DB, opts ...storage.Option) *Storage {
	dialect := MySQLDialect{}
	return NewWithDependencies(Dependencies{
		DB:         db,
		Binder:     dialect,
		Dialect:    dialect,
		Identity:   dialect,
		Locker:     namedlock.MySQL{},
		Classifier: NewMySQLErrorClassifier(),
		Options:    storage.BuildOptions(opts...),
	})
}

// NewPostgres creates a PostgreSQL storage instance.
func NewPostgres(db *sql.DB, opts ...storage.Option) *Storage {
	dialect := PostgresDialect{}
	return NewWithDependencies(Dependencies{
		DB:         db,
		Binder:     dialect,
		Dialect:    dialect,
		Identity:   dialect,
		Locker:     namedlock.Postgres{},
		Classifier: NewPostgresErrorClassifier(),
		Options:    storage.BuildOptions(opts...),
	})
}

// Dependencies contains the database-specific behavior used by Storage.
type Dependencies struct {
	DB         *sql.DB
	Binder     binder
	Dialect    Dialect
	Identity   identityInserter
	Locker     namedlock.Locker
	Classifier ErrorClassifier

	// Options carries the deployment-tunable storage settings. A zero value
	// resolves to the defaults, so a caller that does not tune anything still
	// gets a capped claim path.
	Options storage.Options
}

// NewWithDependencies creates a storage instance whose database-specific
// behavior comes entirely from deps; no store hardwires a dialect.
func NewWithDependencies(deps Dependencies) *Storage {
	rdb := newRebindDB(deps.DB, deps.Binder)
	maxDriversPerApply := deps.Options.MaxDriversPerApply
	if maxDriversPerApply <= 0 {
		maxDriversPerApply = storage.DefaultMaxDriversPerApply
	}
	store := &Storage{
		db:                rdb,
		dialect:           deps.Dialect,
		locks:             &lockStore{db: rdb, dialect: deps.Dialect, identity: deps.Identity, classifier: deps.Classifier},
		plans:             &planStore{db: rdb, identity: deps.Identity, classifier: deps.Classifier, dialect: deps.Dialect},
		applies:           &applyStore{db: rdb, dialect: deps.Dialect, identity: deps.Identity, locker: deps.Locker, classifier: deps.Classifier},
		tasks:             &taskStore{db: rdb, dialect: deps.Dialect, identity: deps.Identity, locker: deps.Locker, classifier: deps.Classifier},
		applyLogs:         &applyLogStore{db: rdb, dialect: deps.Dialect, identity: deps.Identity},
		controlRequests:   &controlRequestStore{db: rdb, identity: deps.Identity, classifier: deps.Classifier, dialect: deps.Dialect, locker: deps.Locker},
		applyComments:     &applyCommentStore{db: rdb, dialect: deps.Dialect},
		planComments:      &planCommentStore{db: rdb, identity: deps.Identity, dialect: deps.Dialect},
		applyOperations:   &applyOperationStore{db: rdb, dialect: deps.Dialect, identity: deps.Identity, locker: deps.Locker, classifier: deps.Classifier, maxDriversPerApply: maxDriversPerApply},
		checks:            &checkStore{db: rdb, dialect: deps.Dialect, classifier: deps.Classifier},
		settings:          &settingsStore{db: rdb, dialect: deps.Dialect, classifier: deps.Classifier},
		freezes:           &freezeStore{db: rdb, dialect: deps.Dialect, identity: deps.Identity, classifier: deps.Classifier},
		freezeOverrides:   &freezeOverrideStore{db: rdb, dialect: deps.Dialect, identity: deps.Identity, classifier: deps.Classifier},
		mergeGateRequests: &mergeGateRequestStore{db: rdb, dialect: deps.Dialect, identity: deps.Identity, classifier: deps.Classifier},
		webhookEvents:     &webhookEventStore{db: rdb, dialect: deps.Dialect, identity: deps.Identity, classifier: deps.Classifier},
		driverPools:       &driverPoolStore{db: rdb, dialect: deps.Dialect},
		artifactReleases:  &artifactReleaseStore{db: rdb, dialect: deps.Dialect, locker: deps.Locker, classifier: deps.Classifier},
		pendingDrops:      &pendingDropStore{db: rdb, dialect: deps.Dialect, locker: deps.Locker, classifier: deps.Classifier},
	}
	if deps.Options.ChangeEvents != nil {
		logger := deps.Options.ChangeEventLog
		if logger == nil {
			logger = slog.Default()
		}
		events := &changeEventRecorder{store: store, sender: deps.Options.ChangeEvents, app: deps.Options.ChangeEventApp, logger: logger}
		store.changeEvents = events
		store.applies.events = events
		store.applyOperations.events = events
	}
	return store
}

// Locks returns the lock store.
func (s *Storage) Locks() storage.LockStore {
	return s.locks
}

// Plans returns the plan store.
func (s *Storage) Plans() storage.PlanStore {
	return s.plans
}

// Applies returns the apply store.
func (s *Storage) Applies() storage.ApplyStore {
	return s.applies
}

// Tasks returns the task store.
func (s *Storage) Tasks() storage.TaskStore {
	return s.tasks
}

// ApplyLogs returns the apply logs store.
func (s *Storage) ApplyLogs() storage.ApplyLogStore {
	return s.applyLogs
}

// ControlRequests returns the control request store.
func (s *Storage) ControlRequests() storage.ControlRequestStore {
	return s.controlRequests
}

// ApplyComments returns the apply comment store.
func (s *Storage) ApplyComments() storage.ApplyCommentStore {
	return s.applyComments
}

// PlanComments returns the plan comment store.
func (s *Storage) PlanComments() storage.PlanCommentStore {
	return s.planComments
}

// ApplyOperations returns the apply-operations store.
func (s *Storage) ApplyOperations() storage.ApplyOperationStore {
	return s.applyOperations
}

// Checks returns the check store.
func (s *Storage) Checks() storage.CheckStore {
	return s.checks
}

// Settings returns the settings store.
func (s *Storage) Settings() storage.SettingsStore {
	return s.settings
}

// Freezes returns the environment freeze store.
func (s *Storage) Freezes() storage.FreezeStore {
	return s.freezes
}

// FreezeOverrides returns the freeze override request store.
func (s *Storage) FreezeOverrides() storage.FreezeOverrideStore {
	return s.freezeOverrides
}

// WebhookEvents returns the durable webhook event inbox store.
func (s *Storage) WebhookEvents() storage.WebhookEventStore {
	return s.webhookEvents
}

// MergeGateRequests returns the durable merge gate request store.
func (s *Storage) MergeGateRequests() storage.MergeGateRequestStore {
	return s.mergeGateRequests
}

// DriverPools returns the store of each server's driver pool.
func (s *Storage) DriverPools() storage.DriverPoolStore {
	return s.driverPools
}

// ArtifactReleases returns the store of artifact releases that left a
// constraint on a live table.
func (s *Storage) ArtifactReleases() storage.ArtifactReleaseStore {
	return s.artifactReleases
}

// PendingDrops returns the index of the tables SchemaBot quarantined.
func (s *Storage) PendingDrops() storage.PendingDropStore {
	return s.pendingDrops
}

// Ping verifies the database connection is alive.
func (s *Storage) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

// Close closes the database connection.
func (s *Storage) Close() error {
	return s.db.Close()
}
