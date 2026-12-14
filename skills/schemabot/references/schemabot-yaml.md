# schemabot.yaml

Each database SchemaBot manages has one `schemabot.yaml`. The directory that holds it is the database's schema directory: the table files sit next to it, or in one subdirectory per namespace. See [Authoring](authoring.md) for the layout.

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

| Key | What it does | When you may change it |
|---|---|---|
| `database` | Names the database as the SchemaBot server registers it. Required. | Don't. Pointing the directory at another database plans these files against that database. A new database gets its own directory, from `schemabot onboard`. |
| `type` | The engine: `mysql`, `vitess`, or `postgres`. Without it, `mysql`. | Don't. It must match how the server registered the database. |
| `ignore_namespaces` | Namespace subdirectories that are never planned or applied, such as a keyspace that only local test infrastructure has. Bare names, not paths. `{env}` is substituted as in directory names. | When the user asks. From that PR on, plans stop reconciling the namespace, and each plan says so under its summary. |
| `ignore_tables` | Live tables the plan neither creates nor drops: another tool's bookkeeping table, a table another team owns, a table a job creates at runtime. A plain entry matches one name exactly. An entry wrapped in slashes, such as `/^events_[0-9]+$/`, is a regular expression over the whole name. | When a plan proposes dropping a table no file declares, and the user confirms SchemaBot should not manage it. Never to clear a drop the user hasn't explained. A table can't be both declared in a file and ignored. |
| `drop_tables` | MySQL only. Exact names of live tables that no file declares and that the plan should drop, such as an online schema change's leftover `_` table, which plans otherwise skip. | Only when the user asks to drop that table. Each drop is an unsafe change that needs `--allow-unsafe`, which you never post. Remove the entry once the drop has landed: left behind, it would drop a table someone later creates under that name. |
| `profile` | The CLI profile `plan` and `apply` use for this directory. Only `init --sample` writes it, and the server ignores it. | Don't. |
| `agents` | Where and when an agent may post `apply` on its own. See [the database's agent policy](command-policy.md#the-databases-agent-policy). | Only when the user asks, and never to widen it on your own. Before adding production, warn the user and ask if they are sure. It takes effect once its PR merges. |

`schemabot onboard` rewrites the file when it regenerates a schema directory, and keeps every key the file already had.

## What the file does not hold

These are set on the SchemaBot server, not in `schemabot.yaml`. Changing them is for whoever runs SchemaBot:

- which environments a database has, and the order a change goes through them;
- which repositories may use the database;
- review and approval requirements, lint rules, and what counts as an unsafe change.

If the user wants one of these changed, say who sets it, and don't edit the file to try.

## Making a change

Change `schemabot.yaml` in a PR like any other change, and read the plan it produces before saying the change worked. The plan comment discloses what `ignore_namespaces` and `ignore_tables` withheld, and lists each `drop_tables` entry that named no table. To make SchemaBot plan a database without changing any setting, use a [nonce edit](pr-blockers.md#reconciling-a-database-that-is-behind-its-files).
