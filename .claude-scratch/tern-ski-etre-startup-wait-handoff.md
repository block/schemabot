# Handoff: tern-ski startup race behind the emergency-status logs

## Goal

A fresh tern-ski pod should start with 0 restarts and log nothing at emergency status in the normal case.

Today every pod logs `failed to discover tern-ski database via Etre` at emergency (Fatal) status, exits, and restarts twice before it starts cleanly. That noise looks like a page-worthy failure, and it slows every rollout.

Done means:

- a draft PR in squareup/gap-ski with the fix and a unit test
- tests passing
- a note on what the log evidence showed

## What we know

- The repo is squareup/gap-ski. The code is in `apps/tern/main.go`, around line 267 on `origin/main` (ecc0c56b):

  ```go
  cluster, err := findTernDatabaseCluster(context.Background(), cp, config.TernDSID)
  if err != nil {
      log.Root().WithError(err).WithFields(log.Fields{
          "cluster_name": config.DatabaseConfig.ClusterName,
          "tern_dsid":    config.TernDSID,
      }).Fatal("failed to discover tern-ski database via Etre")
  }
  ```

- On SKI, Etre traffic goes through the local Envoy egress unix socket (`envoy.ENVOY_EGRESS_SOCKET`). It's wired near lines 226-259, where `envoy.NewTransport` builds the client and `cloud.NewEtreProviderWithCredentials` builds the provider.
- The working theory is that this socket isn't accepting connections yet in the pod's first seconds. The Etre call fails, the container exits, and the second or third start succeeds.
- Evidence from 2026-11-17, when tern-ski staging scaled from 10 to 16 pods (ccd-tern-ski#15):
  - The six new pods started at about 12:37Z.
  - The log line fired 9 times between 12:37:40Z and 12:37:52Z.
  - Each new pod shows `RESTARTS 2`.
  - Older pods show the same 2 restarts from their own starts, so the race predates the scaling.
  - No other errors showed up. The only other warn lines were the usual Sentry and H2C ones.
- Confirmed on 2026-11-17 at 13:14Z, from `kubectl logs --previous` on a pod that restarted three times during the gap-ski#170 rollout. The wrapped error is the egress socket refusing the connection:

  ```
  http.Client.Do: Get "http://production.block-etre.gns.square/api/v1/entities/aurora_cluster?query=dsid%3D...":
  dial unix @egress.sock: connect: connection refused
  ```

  That rollout replaced all 16 pods and logged 32 of these at emergency status between 13:12Z and 13:15Z. Step 1 below is now just a quick recheck.

## Steps

1. **Confirm the cause before changing code.**
   - Search Datadog logs for `@application:tern-ski env:staging "failed to discover tern-ski database via Etre"` around 2026-11-17 12:37Z.
   - Read the wrapped `error` on several events. "connection refused" or "no such file" on the egress socket confirms the theory. Anything else means re-scope before coding.
   - Staging kubectl reads are allowed: `--context ski-staging-green-us-west-2-tern-ski -n tern-ski`. For example, `kubectl logs <pod> --previous` on a recently started pod.
   - Do NOT run kubectl or storage queries against production tern-ski. The auto mode classifier denies them.
2. **Fix it at the root.**
   - Before the first Etre call, wait for the egress to be ready, with a bounded deadline. Either poll until the socket accepts a connection, or retry discovery with backoff only on the "egress not up yet" error class.
   - Keep it fatal after the deadline, so a real misconfiguration still crashloops and pages.
   - Don't retry every error forever, and don't just lower the log level.
   - Check whether other early calls through the egress hit the same race: SchemaBot's Etre resolver (`startSchemaBot`, which sets `EtreHTTPConfig.UnixSocket`), the scheduler's provider, and `squawk.InitClient`. Cover them with the same wait if so; one wait before the first call may be enough.
   - While waiting, log at Info. On each retry, log at Warn with the socket path and attempt count.
3. **Add a unit test** for the wait or retry helper. It should succeed once the dependency comes up, fail after the deadline, and fail at once on a non-transient error. Avoid fixed sleeps: poll with a deadline.
4. **Verify:** `go build ./...`, `go vet ./apps/tern/`, `go test ./apps/tern/`.
5. **Open the PR.**
   - Branch `armand/tern-ski-etre-startup-wait` from `origin/main`, in a gap-ski worktree, for example `.worktrees/etre-startup-wait`.
   - Stage specific files. No `Co-Authored-By` trailer, and never `--no-verify`.
   - Push and open a DRAFT PR. The body is a short paragraph on why, then an aligned ASCII before/after of pod startup, ending with `🤖 Generated with [Claude Code](https://claude.com/claude-code)`.

   ```
   Before                               After

   pod start                            pod start
       |                                    |
       v                                    v
   Etre call via egress                 wait for egress socket
   (socket not up yet)                  (bounded deadline)
       |                                    |
       v                                    v
   Fatal, container exits   x           Etre call succeeds
       |                                    |
       v                                    v
   restart x2, then ready               ready, 0 restarts
   ```

## Constraints

- Keep the diff small. squareup/gap-ski#170 (branch `armand/tern-ski-driver-cap-32`, open and approved) also edits `apps/tern/main.go`, `config.go` and `main_test.go`. It changes `startSchemaBot` and `schemabotServerConfig` to take a `schemabotSizing` argument and wraps the config in `skiConfig`. Avoid touching those signatures so the two PRs don't conflict.
- Don't merge anything. Don't delete files yourself: hand over the removal commands.
- Shift API is read-only, and the production tern-ski cluster and its storage are off limits (see step 1).

## Optional follow-up

- If the SKI mesh supports holding the app container until its sidecar is ready (for example, an annotation set in ccd-tern-ski's pod template), that would fix the race at the platform level. Note it in the PR as an alternative, but keep the in-code wait: it works whatever the pod spec says.
