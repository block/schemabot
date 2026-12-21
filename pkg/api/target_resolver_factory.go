package api

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"

	"github.com/block/schemabot/pkg/awscreds"
	"github.com/block/schemabot/pkg/etre"
	"github.com/block/schemabot/pkg/inventory"
	"github.com/block/schemabot/pkg/secrets"
	"github.com/block/schemabot/pkg/storage"
)

// BuildResolver builds the configured inventory.Resolver — the Etre dynamic
// backend(s) or the static inventory. It fails closed on an ambiguous config
// (both backends configured) and on an empty one (neither configured), so an
// embedder calling this directly gets the same guarantees the server enforces
// rather than a silent backend preference.
func (c TargetResolverConfig) BuildResolver(ctx context.Context, logger *slog.Logger) (inventory.Resolver, error) {
	if err := c.validateTargetConfig(); err != nil {
		return nil, err
	}
	resolver, err := c.buildBackend(ctx, logger)
	if err != nil {
		return nil, err
	}
	return inventory.NewOverrideResolver(resolver, c.Overrides, logger)
}

func (c TargetResolverConfig) validateTargetConfig() error {
	for name, target := range c.Targets {
		if err := target.ValidateTypeSpelling(); err != nil {
			return fmt.Errorf("target_resolver target %q: %w", name, err)
		}
	}
	if len(c.Overrides) > 0 && !c.Enabled() {
		return fmt.Errorf("target_resolver.overrides requires an etre or static backend")
	}
	if err := inventory.ValidateTargetOverrides(c.Overrides); err != nil {
		return fmt.Errorf("target_resolver: %w", err)
	}
	for _, entry := range c.Overrides {
		if target, ok := c.Targets[entry.Target]; ok {
			if len(target.SchemaOverrides) != 0 {
				return fmt.Errorf("target_resolver override target %q already has static schema_overrides", entry.Target)
			}
			if target.DatabaseType != entry.DatabaseType {
				return fmt.Errorf("target_resolver override target %q type does not match static target", entry.Target)
			}
		}
	}
	return nil
}

func (c TargetResolverConfig) buildBackend(ctx context.Context, logger *slog.Logger) (inventory.Resolver, error) {
	etreConfigured := len(c.Etre) > 0
	staticConfigured := c.Configured()
	switch {
	case etreConfigured && staticConfigured:
		return nil, fmt.Errorf("target_resolver configures both etre and static targets. Use one discovery backend")
	case etreConfigured:
		return buildEtreResolvers(ctx, c.Etre, logger)
	case staticConfigured:
		resolver, err := inventory.NewStaticResolver(c.StaticInventory())
		if err != nil {
			return nil, fmt.Errorf("build static target resolver: %w", err)
		}
		logger.Info("gRPC server routing by static target resolver", "targets", len(c.Targets))
		return resolver, nil
	default:
		return nil, fmt.Errorf("target_resolver configures neither etre nor static targets")
	}
}

// buildEtreResolvers builds the Etre-backed resolver(s). A single block resolves
// every request directly (engine selected by its database_type). Multiple blocks
// compose into a TypeRoutingResolver keyed by database type so one data plane
// serves several engines at once and the request's database type selects the
// engine. It fails closed when multiple blocks omit a database_type or collide on
// one, so an ambiguous routing config surfaces at startup, not first request.
func buildEtreResolvers(ctx context.Context, etres []EtreConfig, logger *slog.Logger) (inventory.Resolver, error) {
	if len(etres) == 1 {
		resolver, err := buildEtreResolver(ctx, etres[0], logger)
		if err != nil {
			return nil, fmt.Errorf("build etre resolver: %w", err)
		}
		logEtreResolver(logger, etres[0])
		return resolver, nil
	}

	byType := make(map[string]inventory.Resolver, len(etres))
	for _, cfg := range etres {
		switch {
		case cfg.DatabaseType == "":
			return nil, fmt.Errorf("target_resolver.etre: database_type is required for each resolver when more than one is configured")
		case byType[cfg.DatabaseType] != nil:
			return nil, fmt.Errorf("target_resolver.etre: more than one resolver configured for database_type %q", cfg.DatabaseType)
		}
		resolver, err := buildEtreResolver(ctx, cfg, logger)
		if err != nil {
			return nil, fmt.Errorf("build etre resolver for database_type %q: %w", cfg.DatabaseType, err)
		}
		logEtreResolver(logger, cfg)
		byType[cfg.DatabaseType] = resolver
	}

	router, err := inventory.NewTypeRoutingResolver(byType)
	if err != nil {
		return nil, fmt.Errorf("build per-type etre resolver routing: %w", err)
	}
	routedTypes := make([]string, 0, len(byType))
	for databaseType := range byType {
		routedTypes = append(routedTypes, databaseType)
	}
	sort.Strings(routedTypes)
	logger.Info("gRPC server routing by per-type etre resolvers", "database_types", routedTypes)
	return router, nil
}

// logEtreResolver records that an Etre resolver was built, with the identifiers
// an operator needs to confirm routing at startup.
func logEtreResolver(logger *slog.Logger, cfg EtreConfig) {
	logger.Info("gRPC server etre resolver configured",
		"database_type", cfg.DatabaseType, "entity_type", cfg.EntityType,
		"target_label", cfg.TargetLabel, "credentials", credentialType(cfg.Credentials),
		"env_label", cfg.EnvLabel, "environment_mapping", cfg.EnvironmentMapping)
}

// buildEtreResolver assembles the Etre-backed resolver from config: the Etre
// query client, the engine-specific connection assembler, and the configured
// credential resolver. Lazily-validated fields (host, credentials) are checked
// here so a misconfiguration fails at startup, not first request.
func buildEtreResolver(ctx context.Context, cfg EtreConfig, logger *slog.Logger) (inventory.Resolver, error) {
	assembler, decode, err := etreAssembler(cfg)
	if err != nil {
		return nil, err
	}
	creds, err := buildCredentialResolver(ctx, cfg.Credentials, decode)
	if err != nil {
		return nil, err
	}
	addr, err := secrets.Resolve(cfg.Addr, "")
	if err != nil {
		return nil, fmt.Errorf("resolve target_resolver.etre.addr: %w", err)
	}
	// A secret ref (env:/file:/secretsmanager:) can resolve to "" without error;
	// surface that as a clear config error rather than a generic downstream one.
	if addr == "" {
		return nil, fmt.Errorf("target_resolver.etre.addr resolved to an empty value")
	}
	unixSocket, err := secrets.Resolve(cfg.HTTP.UnixSocket, "")
	if err != nil {
		return nil, fmt.Errorf("resolve target_resolver.etre.http.unix_socket: %w", err)
	}
	client, err := etre.New(etre.Config{Addr: addr, EntityType: cfg.EntityType, UnixSocket: unixSocket, Headers: cfg.HTTP.Headers, Logger: logger})
	if err != nil {
		return nil, fmt.Errorf("build etre client: %w", err)
	}
	return etre.NewEtreResolver(etre.EtreResolverConfig{
		Client:             client,
		TargetLabel:        cfg.TargetLabel,
		Labels:             cfg.Labels,
		EnvLabel:           cfg.EnvLabel,
		EnvironmentMapping: cfg.EnvironmentMapping,
		HostField:          etreHostField(cfg),
		AttributeFields:    resolverAttributeFields(cfg),
		Credentials:        creds,
		Assembler:          assembler,
		TableOwner:         etreTableOwner(cfg),
		WriterProbe:        etreWriterProbe(cfg),
		Logger:             logger,
	})
}

// writerProbeConnectTimeout bounds the dial to each candidate a writer probe
// checks.
const writerProbeConnectTimeout = 5 * time.Second

// etreWriterProbe returns the writer probe for the configured engine, or nil
// for an engine without one, where a lookup matching more than one entity is
// refused. Only MySQL has one: a MySQL target is the server the schema change
// runs on, so the probe checks the server that will be changed.
func etreWriterProbe(cfg EtreConfig) inventory.WriterProbe {
	if cfg.DatabaseType != storage.DatabaseTypeMySQL {
		return nil
	}
	return inventory.MySQLWriterProbe{ConnectTimeout: writerProbeConnectTimeout}
}

// etreHostField returns the entity field holding the connection host for the
// configured engine. MySQL/Strata resolve a MySQL host; Vitess resolves the
// optional vtgate host used for SHOW VITESS_MIGRATIONS progress (its own block,
// since it is independent of the PlanetScale API connection); PostgreSQL reads
// its own block.
func etreHostField(cfg EtreConfig) string {
	switch cfg.DatabaseType {
	case storage.DatabaseTypeVitess:
		return cfg.Vitess.HostField
	case storage.DatabaseTypePostgres:
		return cfg.Postgres.HostField
	default:
		return cfg.MySQL.HostField
	}
}

// etreTableOwner returns the role new tables are created as, which only the
// PostgreSQL engine configures.
func etreTableOwner(cfg EtreConfig) string {
	if cfg.DatabaseType == storage.DatabaseTypePostgres {
		return cfg.Postgres.TableOwner
	}
	return ""
}

// etreAssembler selects the engine-specific connection assembler for the
// configured database type, plus the secret decoder that backend needs. MySQL
// builds a namespace-free DSN from the host; Strata is backed by an Aurora
// cluster reached over the MySQL protocol, so it assembles its connection the
// same way (host + port + credentials → DSN) and reads the same MySQL block;
// Vitess assembles PlanetScale API metadata and decodes a token secret rather
// than a username/password; PostgreSQL connects to one database, so it builds
// a DSN carrying the database name, which it decodes from the credential
// secret. An unsupported type fails closed.
func etreAssembler(cfg EtreConfig) (inventory.ConnectionAssembler, inventory.SecretDecoder, error) {
	switch cfg.DatabaseType {
	case "":
		return nil, nil, fmt.Errorf("target_resolver.etre.database_type is required (%q, %q, %q, or %q)", storage.DatabaseTypeMySQL, storage.DatabaseTypeStrata, storage.DatabaseTypeVitess, storage.DatabaseTypePostgres)
	case storage.DatabaseTypeMySQL, storage.DatabaseTypeStrata:
		if cfg.MySQL.HostField == "" {
			return nil, nil, fmt.Errorf("target_resolver.etre.mysql.host_field is required for the %q engine", cfg.DatabaseType)
		}
		// Strata connects over the MySQL protocol but is a distinct data-plane
		// engine, so the assembler reports the configured type — not plain "mysql" —
		// for the resolver's request-type guard and the resolved target's type.
		return inventory.MySQLConnectionAssembler{Type: cfg.DatabaseType, DefaultPort: cfg.MySQL.DefaultPort}, nil, nil
	case storage.DatabaseTypeVitess:
		return inventory.VitessConnectionAssembler{
			OrganizationAttribute: cfg.Vitess.OrganizationAttribute,
			DatabaseAttribute:     cfg.Vitess.DatabaseAttribute,
			APIURL:                cfg.Vitess.APIURL,
			DefaultPort:           cfg.Vitess.DefaultPort,
		}, inventory.DecodePlanetScaleSecret, nil
	case storage.DatabaseTypePostgres:
		if cfg.Postgres.HostField == "" {
			return nil, nil, fmt.Errorf("target_resolver.etre.postgres.host_field is required for the %q engine", cfg.DatabaseType)
		}
		if cfg.Postgres.CARef != "" {
			if err := inventory.ValidatePostgresCARef(cfg.Postgres.CARef); err != nil {
				return nil, nil, fmt.Errorf("target_resolver.etre.postgres.ca_ref: %w", err)
			}
		}
		if err := inventory.ValidateTableOwner(cfg.DatabaseType, cfg.Postgres.TableOwner); err != nil {
			return nil, nil, fmt.Errorf("target_resolver.etre.postgres.table_owner: %w", err)
		}
		// The inventory does not record the database name, so the credential
		// secret carries it and is decoded as JSON rather than read as a plain
		// password.
		return inventory.PostgresConnectionAssembler{
			DefaultPort: cfg.Postgres.DefaultPort,
			CARef:       cfg.Postgres.CARef,
		}, inventory.DecodePostgresSecret, nil
	default:
		return nil, nil, fmt.Errorf("target_resolver.etre.database_type %q is not supported", cfg.DatabaseType)
	}
}

const (
	credentialTypeSecretRef = "secret_ref"
	credentialTypeAWSSM     = "awssm"
)

// credentialType returns the configured credential backend, defaulting to
// secret_ref.
func credentialType(cfg EtreCredentialsConfig) string {
	if cfg.Type == "" {
		return credentialTypeSecretRef
	}
	return cfg.Type
}

// buildCredentialResolver builds the configured credential backend. Each backend
// is one inventory.CredentialResolver implementation; the data plane is not
// coupled to any single secret store.
func buildCredentialResolver(ctx context.Context, cfg EtreCredentialsConfig, decode inventory.SecretDecoder) (inventory.CredentialResolver, error) {
	switch credentialType(cfg) {
	case credentialTypeSecretRef:
		if cfg.PasswordRef == "" {
			return nil, fmt.Errorf("target_resolver.etre.credentials.password_ref is required")
		}
		// A decoder (a Vitess token, a PostgreSQL RDS-format secret) produces the
		// full credential from the secret, so a configured username would be
		// silently ignored and the engine would authenticate as a role the
		// operator did not configure. Require a username only for the plain
		// username + password form, and reject one alongside a decoder.
		switch {
		case decode == nil && cfg.Username == "":
			return nil, fmt.Errorf("target_resolver.etre.credentials.username is required")
		case decode != nil && cfg.Username != "":
			return nil, fmt.Errorf("target_resolver.etre.credentials.username cannot be combined with an engine that decodes the secret itself (vitess, postgres), because the secret names the user")
		}
		return inventory.SecretRefCredentialResolver{Username: cfg.Username, PasswordRef: cfg.PasswordRef, Decode: decode}, nil

	case credentialTypeAWSSM:
		// Validate required fields with config-path context before loading AWS
		// config, so a misconfiguration fails fast and actionably instead of
		// after (potentially slow) credential-chain resolution. role_arn is
		// optional: without it the backend reads from the caller's own account.
		switch {
		case cfg.Region == "":
			return nil, fmt.Errorf("target_resolver.etre.credentials.region is required for the awssm backend, because it is the data plane's home region")
		case len(cfg.ReachableRegions) > 0 && cfg.RegionAttribute == "":
			return nil, fmt.Errorf("target_resolver.etre.credentials.reachable_regions requires region_attribute, which names the region of each target's cluster")
		case cfg.SecretName == "":
			return nil, fmt.Errorf("target_resolver.etre.credentials.secret_name is required for the awssm backend")
		case cfg.Username != "" && decode != nil:
			return nil, fmt.Errorf("target_resolver.etre.credentials.username (plain-password secrets) cannot be combined with an engine that decodes the secret itself (vitess, postgres)")
		}
		if err := awscreds.ValidateRegions(cfg.Region, cfg.ReachableRegions); err != nil {
			return nil, fmt.Errorf("target_resolver.etre.credentials: %w", err)
		}
		if err := awscreds.ValidateSecretsManagerEndpoints(cfg.Region, cfg.ReachableRegions, cfg.SecretsManagerEndpoints); err != nil {
			return nil, fmt.Errorf("target_resolver.etre.credentials.secrets_manager_endpoints: %w", err)
		}
		awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("load AWS config for target_resolver.etre.credentials: %w", err)
		}
		resolver, err := awscreds.New(awscreds.Config{
			AWSConfig:               awsCfg,
			Region:                  cfg.Region,
			RegionAttribute:         cfg.RegionAttribute,
			ReachableRegions:        cfg.ReachableRegions,
			SecretsManagerEndpoints: cfg.SecretsManagerEndpoints,
			RoleARN:                 cfg.RoleARN,
			ExternalID:              cfg.ExternalID,
			SecretName:              cfg.SecretName,
			AccountAttribute:        cfg.AccountAttribute,
			Username:                cfg.Username,
			Decode:                  decode,
		})
		if err != nil {
			return nil, fmt.Errorf("build target_resolver.etre.credentials awssm resolver: %w", err)
		}
		return resolver, nil

	default:
		return nil, fmt.Errorf("unknown target_resolver.etre.credentials.type %q (want %q or %q)", cfg.Type, credentialTypeSecretRef, credentialTypeAWSSM)
	}
}

// resolverAttributeFields returns the entity attribute fields the resolver must
// surface so the assembler and credential backend can locate their inputs: the
// Vitess organization attribute and the assume-role backend's account attribute,
// alongside any explicitly configured fields.
func resolverAttributeFields(cfg EtreConfig) []string {
	fields := append([]string(nil), cfg.AttributeFields...)
	// Engines that resolve a connection attribute rather than a host surface it
	// here. A new such engine adds a branch; host-based engines (mysql) add none.
	if cfg.DatabaseType == storage.DatabaseTypeVitess {
		orgAttr := cfg.Vitess.OrganizationAttribute
		if orgAttr == "" {
			orgAttr = inventory.MetadataOrganization
		}
		fields = ensureField(fields, orgAttr)
		dbAttr := cfg.Vitess.DatabaseAttribute
		if dbAttr == "" {
			dbAttr = inventory.DefaultDatabaseAttribute
		}
		fields = ensureField(fields, dbAttr)
	}
	if credentialType(cfg.Credentials) == credentialTypeAWSSM {
		// Assume-role mode (role_arn set) resolves the target account from an
		// attribute; own-account mode does not need it.
		if cfg.Credentials.RoleARN != "" {
			accountAttr := cfg.Credentials.AccountAttribute
			if accountAttr == "" {
				accountAttr = "aws_account_id"
			}
			fields = ensureField(fields, accountAttr)
		}
		// The region of each target's cluster comes from an attribute.
		if cfg.Credentials.RegionAttribute != "" {
			fields = ensureField(fields, cfg.Credentials.RegionAttribute)
		}
		// The secret name and username may template over resolved attributes;
		// surface those so the resolver fetches them for the credential backend.
		for _, attr := range awscreds.TemplateAttributes(cfg.Credentials.SecretName) {
			fields = ensureField(fields, attr)
		}
		for _, attr := range awscreds.TemplateAttributes(cfg.Credentials.Username) {
			fields = ensureField(fields, attr)
		}
	}
	return fields
}

// ensureField appends field unless it is already present.
func ensureField(fields []string, field string) []string {
	if slices.Contains(fields, field) {
		return fields
	}
	return append(fields, field)
}
