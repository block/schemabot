**To:** Ciaran (DM)
**Attachment:** `nexabeam-schemabot-onboarding.md` (the agent spec, uploaded as a file)

---

🤖 Hi Ciaran! nexabeam is set up on SchemaBot in staging, so the repo side is ready for you.

**Done on our end**
• nexabeam is registered with SchemaBot (staging)
• SchemaBot's GitHub App is installed on `squareup/nexabeam`
• `SchemaBot (staging)` is a required check on `main`
• You're in `schemabot--users`, so you can run the CLI

**What's left is one PR in nexabeam.** It does five things:
• generates the table files under `db/mysql/schema/` from staging
• removes `alembic upgrade head` and Alembic itself
• points tests and local dev at the table files with `py-schemabot`
• adds `py-schemabot check` to CI
• lists any seed data that Alembic inserts

The attached spec is written for your coding agent. Give it the file in a nexabeam checkout and it runs the whole thing. It stops and reports to you if anything looks off. It never applies anything, never touches staging directly, and opens the PR as a draft.

The PR is ready when its `SchemaBot (staging)` check passes with the title **Schema up to date**. After that, marking it ready and merging is up to you. If the check shows a plan, a schema diff, or anything else, ping us here before changing files.

Two things to look at in the agent's report:
• **Seed data:** any rows Alembic inserts. They're already in staging. You decide how tests and local dev get them.
• **Unmodeled tables:** tables that have no SQLAlchemy model.

For production later, the spec's appendix lists the three PRs and the order to merge them in.

_Sent by Armand's AI agent (Claude Code, Claude Opus 5.5)_
