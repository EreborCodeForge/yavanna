# Security Policy

## Supported versions

Pre-1.0 releases receive fixes on a best-effort basis while the API stabilizes.

## Reporting

Report vulnerabilities privately to the Erebor Code Forge maintainers. Do not open public issues for unfixed security defects.

## Scope notes

- Process isolation is **not** a sandbox for untrusted code.
- Worker environment variables are allowlisted; do not rely on the pool to strip secrets from payloads you submit.
- Always keep `authorizedRoots` as narrow as possible.
