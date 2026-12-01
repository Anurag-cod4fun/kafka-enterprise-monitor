# Conduktor Kafka Operations

A Chromium desktop control room for local and enterprise Kafka operations.

## Prerequisites

- Node.js 20+ (`node -v`)
- JDK 21+ (`java -version`)
- Maven 3.9+ (`mvn -v`)

Install dependencies once from the project root:

```powershell
npm install
```

## Run everything (3 terminals)

**Terminal 1 - Kafka broker** (only if you are testing against a local Kafka):

```powershell
npm run kafka:start
```

**Terminal 2 - Spring Boot backend** (port `38417`):

```powershell
cd backend
mvn spring-boot:run
```

Or from the project root without changing folder:

```powershell
mvn -f backend/pom.xml spring-boot:run
```

**Terminal 3 - Frontend + desktop window:**

```powershell
npm run dev
```

This starts Vite and opens the Electron desktop window. The browser UI is also available at `http://localhost:5173`.

Just the web UI in a Chromium browser, no desktop window (saved connection profiles are disabled here):

```powershell
npx vite
```

## Build installers and archives

Build the backend jar once, then use the native OS build command. GitHub Actions builds all three platforms automatically when a `v*` tag is pushed.

```powershell
npm run backend:build   # produces backend/target/kafka-operations-service-0.1.0.jar
npm run dist:win        # produces release/Kafka Operations Setup 0.1.1.exe
npm run dist:mac        # macOS x64 and arm64 ZIPs; run on macOS
npm run dist:linux      # Linux x64 ZIP; run on Linux
```

The packaged apps include the Spring Boot jar and a bundled Chromium/Electron shell. `release/win-unpacked/` holds the portable Windows folder version.

To publish a GitHub release with Windows, macOS, and Linux assets, push a version tag after committing:

```powershell
git tag v0.1.1
git push origin v0.1.1
```

The release workflow builds on native GitHub-hosted Windows, macOS, and Linux runners and attaches the installer/ZIP artifacts to the release.
The macOS ZIPs are unsigned because Apple Developer signing credentials are not configured; macOS may require approval in Privacy & Security before opening them.

Your friends still need a **Java 21+ runtime** on their machine, because the packaged app does not embed a JRE. To remove that requirement, add `jlink`/`jpackage` output to `extraResources` or ship a JRE folder and start the jar with that `java.exe`.

The service starts without a broker configured. The desktop login screen supplies the connection profile at runtime.

The login flow supports `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, and `SASL_SSL`, including PLAIN and SCRAM credentials plus truststore/keystore paths.

Saved profiles are encrypted with the operating system secure storage through Electron `safeStorage`. Passwords are never returned by the API or shown in the dashboard. Sign out disconnects the active AdminClient; switching profiles creates a new live connection.

## Start local Kafka

For the Kafka 3.9.1 installation at `C:\Dev\kafka_2.13-3.9.1`, use:

```powershell
npm run kafka:start
```

This starts ZooKeeper on `2181` and Kafka on `9092`. The script sets Kafka heap options explicitly because the bundled Windows launcher still calls the removed `wmic` command on current Windows versions.

## Live API

The backend listens on port `38417` by default.

- `POST /api/connections/test` with a Kafka connection profile
- `POST /api/connections/disconnect`
- `GET /api/connections/status`
- `GET /api/cluster/health`
- `GET /api/cluster/overview`
- `GET /api/cluster/config`
- `GET /api/access-control`
- `GET /api/connections/settings`
- `GET /api/topics`
- `GET /api/topics/{topic}/events?partition=0&offset=0&limit=100`
- `POST /api/topics/{topic}/publish` with `{ "key": "optional-key", "value": "{...}", "headers": { "x-test": "true" } }`
- `POST /api/topics/{topic}/test-consumers?fromBeginning=false`
- `GET /api/test-consumers/{sessionId}/events`
- `DELETE /api/test-consumers/{sessionId}`
- `GET /api/consumer-groups`
- `GET /api/consumer-groups/{groupId}/lag`
- `POST /api/topics` with `{ "name": "events", "partitions": 3, "replicationFactor": 1, "configs": { "retention.ms": "604800000" } }`; `configs` is optional and accepts Kafka topic configuration names and string values.
- `DELETE /api/topics/{name}`

The monitoring endpoints return `503` until a connection is active. The dashboard intentionally shows no broker, topic, lag, or throughput values before a successful login.

## Maintainer and License

Developed by **Anurag Patil**. GitHub: [@Anurag-cod4fun](https://github.com/Anurag-cod4fun).

This project is open source under the [MIT License](LICENSE).
