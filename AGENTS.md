# Instructions for coding agents

For any work in this repository. These rules do not grant access to a host or permission to deploy.

- **Know which code is live.** `dev2026/api/` and `dev2026/deploy/` are the source of the production
  Web API. The root `woa23_app.py`, `src/` and `conf/` are the previous application, kept for historical
  reference and as an **unverified rollback candidate**: whether it can still be restored to service has
  not been confirmed. Leave them unchanged unless the task is about them.
- **Merging is not deploying.** Deploying, restarting a service, writing to a database, changing
  GeoServer and sending load to a public endpoint each need the owner's explicit approval for that
  action. An earlier approval, a plan or a passing test does not carry over.
- **Keep the two version series apart.** Repo milestones are `v0.x.y` in `change_log.md`. The API
  version is OpenAPI `info.version` in `dev2026/api/app.py`.
- **The API is published and has external users.** Changing returned values, column names, ordering,
  null handling, status codes or the JSON/CSV format needs an explicit versioning decision.
- **Do not rewrite history.** Files under `runs/`, `dev2026/results/` and `dev2026/specs/evidence/` are
  records. Correct a status with a dated note or a new record.
- **Say what was measured.** Keep observations, inferences and unknowns apart. A response time alone
  does not show which component did the work, whether a cache was used, or how production performs.
- **Keep changes narrow.** Branch from the current GitHub `main` and open a pull request for the owner
  to merge. Do not push old campaign or lab branches as a whole.
- **Never commit or print secrets**: passwords, tokens, private keys, `.env` files or private logs.

Where to start: [`dev2026/README.md`](dev2026/README.md) for source, deployment and versions;
[`dev2026/specs/ROADMAP.md`](dev2026/specs/ROADMAP.md) for status;
[`dev2026/CODEX_REVIEWER.md`](dev2026/CODEX_REVIEWER.md) for the full rules and the reviewer's role;
[the GeoServer / PostGIS guide](dev2026/specs/docs/geoserver-postgis-performance/README.md) for map-service
performance work.
