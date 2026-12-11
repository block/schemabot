# Deployment topology illustrations

These animations share the Spirit workflow GIFs' 1100 × 690 canvas, system fonts, GitHub
light palette and shared-palette encoding. Timing is illustrative.

- `deployment-topologies.html` steps through four topologies, seven seconds each: local only
  on a developer machine, one server, separate staging and production deployments with their
  own GitHub Apps, and a control plane per environment with production's data planes in three
  regions. Each step names who it suits and when to move to the next.
- `deployment-control-data-plane.html` follows one `apply -e production` comment: the production
  control plane stores the apply and sends it over gRPC to the production data plane, which runs Spirit
  on the `shop` database while the control plane polls it and updates the pull request. The
  last step marks which plane holds which credentials.
- `deployment-isolated-environments.html` follows one pull request through separate staging and
  production deployments. Each plans its own environment; staging applies; production reads the
  staging check, accepts it because the trusted staging App created it, and then applies.
- `deployment-regional-rollout.html` plays one production apply across data planes in three
  regions, eleven seconds per `cutover_policy`: `rolling`, `barrier` and `parallel`. Its
  schedule follows the policy definitions in `pkg/storage/types.go`: a later copy starts after
  the earlier region finishes (`rolling`), once it is ready for cutover (`barrier`), or at once
  (`parallel`), and every cutover waits for the regions before it to finish.

From the repository root, with Node.js, Playwright, Chrome and ImageMagick installed:

```sh
node scripts/render-deployments.cjs
```

Pass names to render only some of them, for example
`node scripts/render-deployments.cjs deployment-topologies`. Set `NODE_PATH` if needed to
resolve Playwright, and `CHROME` to override the Chrome executable. Each GIF is written to
`assets/` under its source's name.

After editing, check the encoded GIFs at each step boundary, and check the text against
[docs/deployments.md](../../docs/deployments.md) and the configuration it cites.
