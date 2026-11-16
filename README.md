# DurableFlow

DurableFlow is a learning project for a durable job and workflow execution system. The current slice sets up the TypeScript workspace and PostgreSQL migrations. The job engine is not implemented yet.

## Prerequisites

- Node.js LTS (22 or newer) and npm
- Docker with the Compose plugin and a running Docker engine

## Start the database and apply migrations

```sh
cp .env.example .env
docker compose up -d db
npm install
npm run db:migrate
npm run typecheck
```

PostgreSQL listens only on `127.0.0.1:5432`. The credentials in `.env.example` are for local development only. Compose stores database data in the `postgres_data` volume, so restarting the container does not erase it. Changing database credentials in `.env` after the volume is initialized does not change existing PostgreSQL credentials.

## How migrations work

SQL files in `packages/database/migrations` run in filename order. The runner records each applied file and its SHA-256 checksum in `schema_migrations`. Each file and its record commit in one transaction. If a file fails, its changes roll back. A PostgreSQL advisory lock prevents simultaneous runners from applying the same migration. Never edit an applied migration; add a new one instead. The runner detects edits and stops.

The first migration runs `SELECT 1` to verify the migration path. The next chunk will define job and event tables.

## Troubleshooting

- If Docker cannot connect to its daemon, start Docker Desktop and wait for it to finish starting.
- If port 5432 is in use, stop the other local PostgreSQL service or choose a different host port in `compose.yaml` and update `DATABASE_URL` to match.
- If the database is still starting, check `docker compose ps` and `docker compose logs db`, then retry the migration.
- If authentication fails after changing `.env`, restore the original credentials or deliberately recreate the local database volume. Removing the volume deletes all local database data.
