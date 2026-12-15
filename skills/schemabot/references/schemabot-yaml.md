# schemabot.yaml

`schemabot.yaml` does two jobs. It marks a directory as managed by SchemaBot: SchemaBot finds a database's schema files by finding this file, and the directory that holds it is the database's schema directory. And it holds the client-side settings, the ones a repository sets for itself, such as tables the plan should leave alone or where an agent may apply. Everything else is set on the SchemaBot server, as [What the file does not hold](#what-the-file-does-not-hold) lists.

Each database has one `schemabot.yaml`. Its table files sit next to it, or in one subdirectory per namespace. See [Authoring](authoring.md) for the layout.

```yaml
database: orders
type: mysql
ignore_tables:
  - flyway_schema_history
agents:
  apply:
    environments:
      - staging
    when:
      - approved
      - checks_passed
```

SchemaBot reads the file from the PR's branch when it plans, so a change to it plans on the PR that makes it. A PR that only edits `schemabot.yaml` is still planned. The agent policy is the exception: read it from the default branch, as the [command policy](command-policy.md#the-databases-agent-policy) says.

The file is parsed strictly. An unknown or misspelled key, or a value SchemaBot refuses, fails every plan of the database until it is fixed, and the CLI refuses the file too. Use only the keys below, and never invent one for a setting this file does not hold.

## The keys

| Key | What it does | When to change it |
|---|---|---|
| `database` | Names the database as the SchemaBot server registers it. Required. | It is set at onboarding and stays. The server decides which repositories and schema directories may manage each database, so a directory can name only a database the server lets it manage. A new database gets its own directory from `schemabot onboard`. |
| `type` | The engine: `mysql`, `vitess`, or `postgres`. Without it, `mysql`. | It is set at onboarding and stays. It must match how the server registered the database. |
| `ignore_namespaces` | Namespace subdirectories that are never planned or applied, such as a keyspace that only local test infrastructure has. Bare names, not paths. `{env}` is substituted as in directory names. | When the user asks. From that PR on, plans stop reconciling the namespace, and each plan says so under its summary. |
| `ignore_tables` | Live tables the plan neither creates nor drops: a table a library creates and manages for itself, such as Flyway's `flyway_schema_history` or Quartz's `QRTZ_` tables, or a table a job creates at runtime, such as a monthly `events_202612`. A plain entry matches one name exactly. An entry wrapped in slashes, such as `/^events_[0-9]+$/`, is a regular expression over the whole name. | When a plan proposes dropping a table no file declares, and the user confirms SchemaBot should not manage it. Never to clear a drop the user hasn't explained. A table can't be both declared in a file and ignored. |
| `drop_tables` | MySQL only. Exact names of live tables that no file declares and that the plan should drop, such as an online schema change's leftover `_` table, which plans otherwise skip. | Only when the user asks to drop that table. Each drop is an unsafe change that needs `--allow-unsafe`, which you never post. Remove the entry once the drop has landed: left behind, it would drop a table someone later creates under that name. |
| `profile` | The CLI profile `plan` and `apply` use for this directory. Only `init --sample` writes it, and the server ignores it. | It is the user's own CLI setting. Change it only when they ask. |
| `agents` | Where and when an agent may post `apply` on its own. See [the database's agent policy](command-policy.md#the-databases-agent-policy). | Only when the user asks, and never to widen it on your own. Before adding production, warn the user and ask if they are sure. It takes effect once its PR merges. |

`schemabot onboard` rewrites the file when it regenerates a schema directory, and keeps every key the file already had. It doesn't keep comments, so a `# nonce` line goes away.

## What the file does not hold

These are set on the SchemaBot server, not in `schemabot.yaml`. Changing them is for whoever runs SchemaBot:

- which environments a database has, and the order a change goes through them;
- which repositories and schema directories may manage the database;
- review and approval requirements, lint rules, and what counts as an unsafe change.

If the user wants one of these changed, tell them who sets it. Editing the file can't change it.

## Comments and the nonce edit

SchemaBot ignores comments in the file, which makes a comment line the way to plan a database without changing a setting. A database can fall behind files that are already correct, after a missed apply or on a freshly created database, and SchemaBot plans only a PR that changes something under the schema directory. A **nonce edit** adds or removes a comment line such as `# nonce` in `schemabot.yaml`. The PR then changes the schema directory, so SchemaBot plans the whole database against its files, including tables the PR didn't touch. Leave the line in place and toggle it the other way next time.

Read that plan closely before any apply. It surfaces drift you would otherwise apply blind, such as a `DROP` nobody expected. See [Reconciling a database that is behind its files](pr-blockers.md#reconciling-a-database-that-is-behind-its-files).

## Making a change

Change `schemabot.yaml` in a PR like any other change, and read the plan it produces before saying the change worked. The plan comment discloses what `ignore_namespaces` and `ignore_tables` withheld, and lists each `drop_tables` entry that named no table. To plan a database without changing a setting, use a [nonce edit](#comments-and-the-nonce-edit).
