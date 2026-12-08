# Spark Connect propagation PoC — offline demo bundle

A self-contained copy of the proof of concept for a machine with **docker and Docker Compose and
nothing else**: no JDK, no Python, no Maven, no internet. Every image is in the bundle, and every
walkthrough and test runs in a container.

What the PoC shows is in [docs/README.md](docs/README.md) (the repository's README) and
[docs/AUTHZEN-SUMMARY.md](docs/AUTHZEN-SUMMARY.md). In short: a user's OIDC token travels through
Apache Spark Connect into an Apache Polaris catalog and down to per-user credentials on object
storage, OpenFGA decides every catalog operation and RPC over the AuthZEN API, and one correlation
ID can be grepped across every service.

## Quick start

```bash
tar xzf spark-connect-poc-offline-<date>.tar.gz
cd spark-connect-poc-offline
./install.sh            # load images, check /etc/hosts, start, seed the tables (5-10 minutes)
./demo.sh walkthrough   # alice and bob: same server, same query, different answers
```

## Requirements

- Docker Engine (or Docker Desktop) with the **Compose v2 plugin, 2.24 or later**.
- The **architecture the bundle was built on** — see `platform:` in `images/MANIFEST.txt`.
  Images are not portable between amd64 and arm64.
- About **8 GB of RAM** for Docker, and disk for the images (the tarball is a few GB; loaded,
  roughly twice that).
- The host ports listed under [Ports](#ports) free.
- `sudo` once, for the `/etc/hosts` line below — only if you want to use a browser.

## Why `/etc/hosts`

Keycloak puts one issuer, `http://keycloak:8080/realms/spark`, into every token, and every party
must reach Keycloak at exactly that URL or token validation fails. Inside the compose network the
service names resolve by themselves. The **browser** on this machine needs them as loopback
aliases:

```
# spark-connect-propagation PoC
127.0.0.1 keycloak polaris polaris-console minio spark-connect spark-master
```

`install.sh` checks for them, prints the command, and asks before running it with `sudo`. Without
them the stack still runs, and `./demo.sh sparql`, `smoke` and `test` still work (they sign in
headlessly, from inside the network); the device-flow walkthrough and the consoles need them.

The two consoles are opened on **`localhost`**, not on their service names: they sign in with PKCE,
which needs `crypto.subtle`, which browsers offer only on HTTPS or `localhost`.

## The walkthroughs

| | |
|---|---|
| `./demo.sh walkthrough` | Device flow: open the printed URL in a browser, sign in as alice, then bob **in a private window**. Same queries, different answers, and a correlation ID to trace |
| `./demo.sh jvm` | The same walkthrough driven by the JVM client: same server, same headers, client-minted operation ids |
| `./demo.sh rust` | ...and by the Rust client, which scopes its correlation ID to the session rather than a block |
| `./demo.sh sparql` | The same two users asking in SPARQL through Ontop. Polaris refuses bob, because the query reaches Spark Connect *as bob* |
| `./demo.sh cid <uuid>` | Every log line with that correlation ID, in Spark Connect, Polaris and OpenFGA |
| `./demo.sh test` | The end-to-end suite (`./demo.sh test -k authzen` for a part of it) |
| `./demo.sh smoke` | One query as alice, the quickest sign of life |
| `./demo.sh seed` | Recreate the demo tables (install.sh does it once) |
| `./demo.sh policy` | Reload the OpenFGA policy after editing `docker/openfga/setup.py` |
| `./demo.sh urls` | Where everything is |

In a browser, sign in as **alice/alice** or **bob/bob**:

| URL | |
|---|---|
| http://localhost:3000 | Polaris console — bob cannot see the `restricted` namespace |
| http://localhost:3002 | SPARQL console — same SPARQL, different answers per user |
| http://localhost:3001 | Marquez — lineage, with the correlation ID and caller on every run |
| http://localhost:3003 | The slide decks (if the bundle has them) |
| http://keycloak:8080 | Keycloak admin (admin/admin) |
| http://localhost:9001 | MinIO console (minio_root/m1n1opwd) |

If the bundle was built with the slide decks, they are served at **http://localhost:3003**, from
the `slides` container (nginx; `.env` turns its profile on). They load nothing from the network.
In a deck, **S** opens the speaker notes, **F** goes full screen, **Esc** shows the overview.

## Managing it

`.env` points compose at both `compose.yaml` and `compose.offline.yaml`, so plain `docker compose`
works in this directory:

```bash
docker compose ps                    # or ./demo.sh status
docker compose logs -f polaris       # or ./demo.sh logs polaris
docker compose down                  # stop, keep the data
./install.sh --skip-load             # start again
./uninstall.sh                       # stop and wipe the data volumes
./uninstall.sh --keep-data           # stop, keep the volumes
./uninstall.sh --images              # also remove the loaded images
```

## What is in here

```
install.sh              load images, /etc/hosts check, up, seed
demo.sh                 the walkthroughs and checks, each in the client container
uninstall.sh            tear down
compose.yaml            the repository's compose file, unchanged
compose.offline.yaml    overlay: no builds, no pulls, digest-pinned images retagged
.env                    COMPOSE_FILE, COMPOSE_PROFILES (slides) and the Spark Connect pre-shared key
docker/                 what compose bind-mounts: realm, OpenFGA policy, Polaris bootstrap, audit sink
client/ demo/ tests/    the Python client, walkthroughs and suite, mounted into the client container
                        (the JVM and Rust walkthroughs are images of their own, demo-jvm and demo-rust)
docs/                   the PoC's README, AuthZEN summary, findings
images/                 images.tar.gz and MANIFEST.txt (image ids, commit, platform)
```

`compose.offline.yaml` sets `pull_policy: never` on every service, so a missing image fails at once
instead of hanging on a network that is not there. It also points the two digest-pinned MinIO
images at a plain tag, because `docker load` restores tags but not repository digests.

## Ports

8080 Keycloak · 8181/8182 Polaris · 3000 Polaris console · 9000/9001 MinIO · 8093 OpenFGA ·
15002 Spark Connect · 4040 Spark driver UI · 7077/8082 Spark master · 8081 Spark worker ·
3001 Marquez web · 5000/5001 Marquez API · 8090 Ontop · 3002 SPARQL console · 3003 slides

## Troubleshooting

- **`install.sh` says the compose version is too old.** `compose.offline.yaml` needs `!reset`,
  which arrived in Compose 2.24.
- **`No such image` / `pull access denied`.** An image did not load. Re-run `./install.sh`
  without `--skip-load`; it lists exactly what is missing.
- **A setup container failed** (`minio-setup`, `openfga-setup`, `polaris-setup`). `install.sh`
  prints its log. Most often a data volume from an older run: `./uninstall.sh`, then
  `./install.sh --skip-load`.
- **alice's queries fail with `token exchange rejected ... Invalid token`.** Her Keycloak session
  ended, usually because she was signed out to make room for bob. Sign bob in from a private window
  instead; alice's window must stay signed in.
- **The device-flow URL does not open.** `keycloak` does not resolve on this machine — add the
  `/etc/hosts` line above.
- **The console's sign-in button does nothing / mentions `digest`.** Open it on
  `http://localhost:3000` (or `:3002`), not on the service name.
- **`UNAUTHENTICATED: No authentication token provided`.** That is Spark's pre-shared key, not the
  user's token: `CONNECT_SHARED_SECRET` in `.env` must be the same for server and client, which it
  is unless you edited only one side.
- **The SPARQL demo finds no tables.** `./demo.sh seed`.
- **Port 8080 is taken.** Keycloak has to be on 8080: the port is part of the issuer every token
  carries, `http://keycloak:8080/realms/spark`. Free the port; remapping it breaks sign-in.
