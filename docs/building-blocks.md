# Building blocks: use as much as you need

SchemaBot runs MySQL changes through [Spirit](https://github.com/block/spirit) and PostgreSQL
changes through [pg-sprite](https://github.com/block/pg-sprite). Both are open source engines that
work without SchemaBot, as a CLI or a Go library, so you can start with one binary and add
SchemaBot when you want more. Vitess changes run through PlanetScale, whose CLI you can use the
same way.

The engines do the hard part: changing large live tables while your application keeps reading and
writing them. SchemaBot adds the workflow around them: the plan, your policies, and the apply from
a terminal or a pull request, across every database. It is the same shape as OkHttp and Retrofit:
each works on its own, and they work better together.

![SchemaBot runs on two engines that each work on their own: Spirit for MySQL and pg-sprite for PostgreSQL. Vitess changes run through PlanetScale deploy requests, using planetscale-go. The same shape as Retrofit on OkHttp on Okio.](../assets/building-blocks.svg)

## Spirit for MySQL

[Spirit](https://github.com/block/spirit) changes tables on MySQL 8.0 and later. It tries an instant
change first. Otherwise it copies rows and replays changes in parallel, checks every row by checksum
before cutover, and resumes from a checkpoint after a crash.

Run one statement online:

```bash
brew install block/tap/spirit
spirit migrate --host localhost:3306 --username user --password pass \
               --database app --statement 'ALTER TABLE orders ADD COLUMN note TEXT'
```

Or describe the schema you want and let Spirit work out the statement. Keep a directory of
`CREATE TABLE` files, edit one, and `diff` prints the DDL that moves the live database there,
linted, without running anything. Pass that DDL to `migrate --statement` to run it, one
statement at a time or several `ALTER TABLE`s together:

```bash
spirit diff --source-dsn 'user:pass@tcp(localhost:3306)/app' --target-dir schema/
```

`migrate` never blocks reads or writes. Spirit's [usage guide](https://github.com/block/spirit/blob/main/docs/README.md)
covers the rest.

## pg-sprite for PostgreSQL

[pg-sprite](https://github.com/block/pg-sprite) changes tables on PostgreSQL 14 through 18. It works
out what a change would lock and rewrite, runs the safest sequence that reaches the same end state,
and refuses when it cannot prove one. Everyday changes run with short locks; rewriting a whole table
is in preview.

Run one statement online, with a dry run first that shows the locks and steps and executes nothing:

```bash
brew install block/tap/pg-sprite
export PGSPRITE_URL='postgres://user:pass@localhost:5432/app'
pg-sprite migrate --dry-run --alter 'ALTER TABLE orders ADD COLUMN note TEXT'
pg-sprite migrate --alter 'ALTER TABLE orders ADD COLUMN note TEXT'
```

Or describe the schema you want and let pg-sprite work out the statements. `pull` writes one
`CREATE TABLE` file per live table; edit one, and `diff` shows the plan that moves the live table
there without running anything. `migrate --desired` runs it:

```bash
pg-sprite pull --out schema
pg-sprite diff --desired schema/orders.sql
pg-sprite migrate --desired schema/orders.sql
```

`pg-sprite lint` checks a file with no database at all. pg-sprite's
[quick start](https://github.com/block/pg-sprite#quick-start) covers the rest.

## PlanetScale for Vitess

PlanetScale is a hosted platform rather than an open source engine, though it is built on
[Vitess](https://github.com/vitessio/vitess), which is. SchemaBot talks to it through
[`planetscale-go`](https://github.com/planetscale/planetscale-go), PlanetScale's open source Go
client, and runs Vitess changes as
[deploy requests](https://planetscale.com/docs/vitess/schema-changes/deploy-requests).
PlanetScale's own tooling is excellent, and SchemaBot is built to complement it, not replace it.

For one change, PlanetScale's [`pscale` CLI](https://planetscale.com/docs/cli) drives a deploy
request directly. Make the change on a branch, open a deploy request, review its diff, and deploy
it. Vitess runs it online on every shard:

```bash
brew install pscale
pscale branch create app add-note
pscale shell app add-note        # ALTER TABLE orders ADD COLUMN note TEXT;
pscale deploy-request create app add-note
pscale deploy-request diff app 1
pscale deploy-request deploy app 1
```

To drive the same deploy requests from your own Go code, use
[`planetscale-go`](https://github.com/planetscale/planetscale-go), as SchemaBot does. The
[`deploy-request` reference](https://planetscale.com/docs/cli/deploy-request) covers the rest.

## When to use SchemaBot

An engine is the lightest way to run a schema change: one binary and a connection string, with
nothing to set up. Reach for SchemaBot when you want any of these around the change:

- **GitOps:** your repository is the source of truth for every environment, and each change follows from a commit.
- **Guardrails:** lint, review gates, and policies, enforced by the server.
- **Environments:** promotion through them in order, staging before production.
- **Control:** follow progress, then stop, time the cutover, cancel, or roll back where the engine supports it.
- **One workflow** for MySQL, Vitess, and PostgreSQL, from a terminal or a pull request.
- **History:** a queryable record of every schema and change, for you, your team, or an agent.

You do not need all of that on day one. The SchemaBot CLI is the on-ramp: [`schemabot init`](init.md)
brings a database into schema files in any directory, and `schemabot plan` and `schemabot apply`
run changes from your terminal, with no Git repository or pull request involved. Put the files
under Git when you are ready, and the rest of the workflow follows.
