# TaskMesh Local Release

The local release configuration packages the backend, worker,
and frontend as separate container images.

Reviewed infrastructure candidates provide PostgreSQL 16.16,
Redis 8.2.13, and Kafka 4.3.2.

## Verification

Run the disposable release verifier from the repository:

    python3 scripts/verify-local-release.py --confirm-disposable-environment

The verifier generates unique project names and credentials.

It packages the application using the local Maven and npm
toolchains and builds container images from digest-pinned
runtime bases resolved during verification.

The gateway is published only on loopback. Infrastructure
services are not published directly to the host.

Application containers run as a non-root user with read-only
root filesystems, dropped Linux capabilities and temporary
writable filesystems.

The disposable database is used to verify Flyway migrations,
authentication, worker registration, distributed job
execution, logical backup and restoration.

The verifier removes only its own uniquely named Compose
project and volumes after collecting evidence.

Private reports and database backups remain under .git.
The generated credentials are not committed.

## Limitations

This is a local release verification configuration.

Kafka uses PLAINTEXT inside the isolated release network.
Production use requires authenticated Kafka listeners,
transport encryption, external secret management, and
production-specific network policies.

Runtime base images and OS packages must be rescanned
before deployment.

Existing-volume upgrade and rollback rehearsal,
deterministic worker coverage, browser verification,
and final production release approval remain separate
acceptance requirements.

## Internal transport security

The release backend serves HTTPS on port 8093.

Each disposable verification run generates a private
certificate authority and a backend certificate with
the DNS subject alternative name backend.

The worker uses a dedicated Java PKCS12 truststore.
Nginx verifies the upstream certificate chain and DNS
identity before forwarding API and WebSocket requests.

Certificate verification and the existing worker HTTPS
requirement remain enabled.

Only the backend receives its encrypted private-key
keystore. The signing CA private key is removed after
certificate generation.

Generated TLS material remains under the private
verification directory inside .git and is not committed.

The browser gateway remains loopback HTTP for local
verification. Public-facing HTTPS, production certificate
management, authenticated Kafka transport, and other
production security controls remain separate requirements.

## Release verification results

See [Release Verification](release-verification.md) for the completed integration, backup, upgrade, rollback and coverage verification results.

Final production deployment approval remains separate.
