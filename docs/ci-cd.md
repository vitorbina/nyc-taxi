# CI/CD and deployment

Every push to `main` is checked by GitHub Actions and, only if every check passes, deployed to a server running [Dokploy](https://dokploy.com). Pull requests get the same checks without the deploy.

```
push to main
  └─ GitHub Actions (.github/workflows/ci.yml)
       ├─ lint   ruff check + ruff format --check
       ├─ stack  production env names = .env.example → compose config → build every image
       │         → DAG import + dbt parse inside the built Airflow image
       │         → stack up with .env.example values, wait until healthy (scripts/ci/check_stack_up.sh)
       └─ deploy (needs lint + stack, push to main only)
            ├─ sops decrypt deploy/production.enc.env  (key: SOPS_AGE_KEY secret)
            ├─ POST {DOKPLOY_URL}/api/compose.saveEnvironment  (the env, like pasting it in Environment)
            └─ POST {DOKPLOY_URL}/api/compose.deploy
                 └─ Dokploy: re-clone the repo, write .env, docker compose -f docker-compose.yml up -d --build
                      └─ compose recreates only the services whose image or config changed
```

| Trigger | lint | stack | deploy |
|---|---|---|---|
| push to `main` | ✓ | ✓ | ✓ (if both pass) |
| pull request | ✓ | ✓ | skipped |
| manual run (Actions → CI → Run workflow) | ✓ | ✓ | skipped |

The stack-up check starts every service on the runner and passes only when:
- `minio-init`, `airflow-init` and `superset-init` exited 0;
- MinIO, Trino, Airflow (scheduler + DAG processor) and Superset report healthy;
- Trino lists the schemas of the `hive` catalog, so the metastore and MinIO are wired;
- Superset has the dashboards, and Airflow has every DAG the image parses, with no import errors;
- the `viewer` login works on Superset, Airflow and the MinIO console.

On failure it prints `docker compose ps -a` and the logs of the services still pending. The lake is empty on the runner, so nothing runs a DAG. To run it locally on a machine without the stack up: `cp .env.example .env && docker compose -f docker-compose.yml build && bash scripts/ci/check_stack_up.sh`. The host ports can be changed through `SUPERSET_PORT`, `AIRFLOW_PORT`, `MINIO_PORT`, `MINIO_CONSOLE_PORT` and `TRINO_PORT`.

A newer push to the same branch cancels the run still in progress (`concurrency`). The workflow token is read-only (`permissions: contents: read`).

## Configuration

| Where | Name | What |
|---|---|---|
| GitHub → Settings → Secrets and variables → Actions → **Secrets** | `DOKPLOY_API_KEY` | Dokploy API key (Profile → API/CLI Keys), scoped to the organization that owns the project. Nobody can read it back, and Actions masks it in logs. |
| same page → **Secrets** | `SOPS_AGE_KEY` | The age private key (`AGE-SECRET-KEY-1...`) that decrypts `deploy/production.enc.env`. See [Production secrets](#production-secrets-sops). |
| same page → **Variables** | `DOKPLOY_URL` | Dokploy panel base URL |
| same page → **Variables** | `DOKPLOY_COMPOSE_ID` | ID of the compose service (the last part of its URL in the panel) |
| `deploy/production.enc.env` (in git, encrypted) | the app's production `.env` | Every variable in `.env.example`, with production values. The deploy job sends it to Dokploy → **Environment**, and Dokploy writes it next to `docker-compose.yml`. |

On the Dokploy service: provider GitHub, branch `main`, compose path `./docker-compose.yml`, **Autodeploy OFF**.

Without `DOKPLOY_API_KEY` (a fork, for example) the deploy job prints a notice and exits successfully. With it but without `SOPS_AGE_KEY`, the job fails: deploying without the production env would be worse.

### Why the API and not the webhook URL

Dokploy's webhook URL is meant to be called by GitHub itself. It reads the branch from GitHub's push payload, and it only works with Autodeploy ON. With Autodeploy ON, every push deploys immediately, without waiting for CI. The API call works with Autodeploy OFF, so only a green CI deploys. The call uses `curl --fail-with-body`, so any error response fails the job and prints Dokploy's message. An early version used the webhook with plain `--fail`: Dokploy answered `301 {"message":"Branch Not Match"}`, and the job went green without deploying anything.

### Rotating the API key

1. Dokploy → Profile → API/CLI Keys → generate a new key (organization: the project's, with an expiration date).
2. `gh secret set DOKPLOY_API_KEY` and paste it.
3. Delete the old key in Dokploy.

When a key expires, the next deploy job fails with Dokploy's error, so it shows up right away.

## Production secrets (SOPS)

The production `.env` lives in git, encrypted with [SOPS](https://github.com/getsops/sops) and [age](https://github.com/FiloSottile/age): `deploy/production.enc.env`. SOPS encrypts each **value** and leaves the **names** readable, so a diff shows which variable changed, never its value:

```
MINIO_ROOT_PASSWORD=ENC[AES256_GCM,data:gLQX...,type:str]
```

| Key | Where it lives | What it does |
|---|---|---|
| age **public** key (`age1...`) | `.sops.yaml`, in git | Encrypts. Anyone can see it; it can't decrypt anything. |
| age **private** key (`AGE-SECRET-KEY-1...`) | the admin's `~/.config/sops/age/keys.txt`, a password manager, the `SOPS_AGE_KEY` GitHub secret | Decrypts. Whoever has it reads every production value. |

GitHub secrets can't be read back, so the password manager copy is the backup: if the private key is lost everywhere else, the encrypted file can't be opened by anyone.

**The encrypted file is the source of truth.** Every deploy overwrites Dokploy → Environment with it, so a value changed only in the Dokploy panel is reverted on the next deploy. Treat that screen as read-only.

### Changing a value

Tools: `sops` 3.13.3 and `age` 1.3.2.

```bash
sops edit deploy/production.enc.env      # opens decrypted in $EDITOR, re-encrypts on save
git commit -am "Change <VARIABLE>" && git push   # CI sends the new env to Dokploy and deploys
```

`sops decrypt deploy/production.enc.env | cut -d= -f1` lists the names without the values.

A new variable goes into `.env.example` **and** the encrypted file in the same commit: the `stack` job compares their names (`scripts/ci/check_env_names.sh`, no key needed) and fails when they differ.

**Values read only once.** `POSTGRES_*_PASSWORD` is only used when the database volume is created. To rotate one, change it in the database first (`ALTER USER ... PASSWORD ...`), then in the file, or Airflow, Hive or Superset lose their connection. `SUPERSET_SECRET_KEY` encrypts the database connections Superset has saved: rotating it needs `superset re-encrypt-secrets` with the previous key.

### Adding a person, or replacing the key

1. The new person runs `age-keygen -o ~/.config/sops/age/keys.txt` and shares only the public key.
2. Add it to `.sops.yaml` (comma-separated after the existing one).
3. `sops updatekeys deploy/production.enc.env`, then commit both files.

To replace a compromised key, do the same with a new key, remove the old one from `.sops.yaml`, update the `SOPS_AGE_KEY` secret, and **rotate the values** too: the old key still opens the file's previous versions in git history.

## Images are the deploy artifact

Code and configuration are built into the images:

- **Airflow:** `airflow/dags`, `airflow/utils`, `airflow/staging`, `dbt`
- **Trino:** `trino/etc`
- **Superset:** `superset_config.py`, plus the dashboards zip, built from the YAML in `dashboards/`

Only data and state live in volumes.

**Why not bind mounts:** Dokploy deletes and re-clones the repo folder on every deploy. A running container that compose doesn't recreate keeps its bind mount pointing at the deleted folder. On the server, the Airflow containers saw empty `dags/` and `dbt/` folders after the first redeploy. With the code in the image, a code change produces a new image, and compose recreates exactly the containers that use it.

**Local development** still binds the Airflow code, so edits apply without a rebuild. That happens in `docker-compose.override.yml`, which `docker compose` loads automatically. The server and CI pass `-f docker-compose.yml`, so they never load it. That's why CI also checks the DAGs and dbt against the code **inside the built image**: it is the exact artifact the server runs.

**Airflow state** lives in the `airflow_state` volume, shared by every Airflow container. It holds one `airflow.cfg` and the generated passwords file. Airflow writes `airflow.cfg` on first start (`airflow-init` runs first) with random secrets: the JWT secret that signs task tokens, and the Fernet key that encrypts Variables. When each container generated its own, the API rejected the scheduler's tokens, and tasks failed before writing a single log line.

## Public URLs

Only **Superset**, **Airflow** and the **MinIO console** are published, through Dokploy → Domains (Traefik). The MinIO S3 API (9000) stays internal, and so does Trino, which has no authentication. All published host ports are bound to `127.0.0.1`.

| Service | URL | Dokploy Domains: service / container port |
|---|---|---|
| Superset | https://superset-nyctaxi.useshelfie.com | `superset` / 8088 |
| Airflow | https://airflow-nyctaxi.useshelfie.com | `airflow-webserver` / 8080 |
| MinIO console | https://minio-nyctaxi.useshelfie.com | `minio` / 9001 |

Each one has a read-only `viewer` login for the demo, set on every start by the init containers from `AIRFLOW_VIEWER_PASSWORD`, `SUPERSET_VIEWER_PASSWORD` and `MINIO_VIEWER_PASSWORD`, so a server rebuilt from scratch gets them back. (Airflow's user itself is declared in `SIMPLE_AUTH_MANAGER_USERS`; `airflow-init` writes its password into the passwords file before the other containers start.) The MinIO viewer can browse and download the lake bucket, nothing else.

The DNS records are on Cloudflare, **proxied** (orange cloud): browsers talk HTTPS to Cloudflare, which serves its Universal SSL certificate for `*.useshelfie.com` and forwards to the server. Domain changes in Dokploy apply on the next deploy.

**Use one-level names.** A wildcard certificate covers exactly one label: `*.useshelfie.com` matches `superset-nyctaxi.useshelfie.com` but not `superset.nyctaxi.useshelfie.com`. The two-level name was the first attempt, and browsers failed with `ERR_SSL_VERSION_OR_CIPHER_MISMATCH`: Cloudflare had no certificate to offer for it. Hence the hyphen. (Two-level names need Cloudflare Advanced Certificate Manager, a paid add-on.)

Before the real domains, Dokploy's generated test hosts (`*.sslip.io`, HTTP only) were used. They're gone.

## Operating the server (no SSH)

Dokploy → compose service → **General → Open Terminal** opens a shell in any container.

- **Airflow admin password:** in the `nyc_airflow_webserver` terminal, run `cat /opt/airflow/state/simple_auth_manager_passwords.json.generated`.
- **Seed data:** in the `nyc_airflow_scheduler` terminal, run the commands below. `scripts/backfill.sh` detects that it runs inside the Airflow container and calls the `airflow` CLI directly. `setsid nohup` keeps it running after the terminal closes. The log is in the logs volume.

  ```bash
  curl -fsSL -o /tmp/backfill.sh https://raw.githubusercontent.com/<owner>/nyc-taxi/main/scripts/backfill.sh
  setsid nohup bash /tmp/backfill.sh 2025-01-01 2025-03-01 > /opt/airflow/logs/seed.log 2>&1 < /dev/null &
  tail -f /opt/airflow/logs/seed.log
  ```

- **Logs and deploy history:** use the service's Logs and Deployments tabs.
- Avoid pushing to `main` while a long backfill runs. A deploy that changes the Airflow image recreates the scheduler, and that kills the running tasks.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `Build the images` fails with `digest mismatch` on every Hive jar, all with the same digest | The download returned an error page instead of the jar. Maven Central intermittently served one to GitHub runners. | The jars come from Google's Maven Central mirror. `ADD --checksum` still pins the exact files, so a wrong download can never get into an image. |
| Deploy job green, but no new deployment in Dokploy | The call wasn't rejected with a 4xx/5xx (see the webhook note above). | The job prints Dokploy's response. A real deploy answers `{"success":true,"message":"Deployment queued",...}`. |
| DAGs disappear (`is_stale: True`) after a deploy | A bind mount pointed at the re-cloned folder. | Code is in the images now (see above). |
| `ERR_SSL_VERSION_OR_CIPHER_MISMATCH` on a new subdomain | Two-level name (`a.b.useshelfie.com`): Cloudflare's `*.useshelfie.com` certificate doesn't cover it. | Use a one-level name (`a-b.useshelfie.com`). See Public URLs. |
| Tasks fail with empty log files | Airflow containers with different JWT secrets. | One shared `airflow.cfg` (`AIRFLOW_CONFIG` on the state volume). |
