# Security Policy

## Reporting a vulnerability

**Please do not report security vulnerabilities through public GitHub
issues, pull requests, or discussions.** Exploit details in public threads
put every downstream deployment at risk before a fix exists.

Report privately through GitHub's Private Vulnerability Reporting:

<https://github.com/dhjohan/relayd/security/advisories/new>

If that form is unavailable (maintainer has not enabled it yet), contact
[@dhjohan](https://github.com/dhjohan) via GitHub and ask for a private
channel. Do not paste exploit code or secrets into public threads.

### What to include

- Affected component and commit/version
- Reproduction steps or a minimal proof of concept
- Impact assessment (what an attacker gains, who is exposed)
- Suggested mitigation, if any

### Process

- Best-effort acknowledgment target: 72 hours
- Please allow a reasonable fix window before public disclosure; we will
  coordinate timing and credit
- This project is pre-1.0: only the `main` branch is supported

## Scope notes

relayd handles customer webhook signing secrets and delivers payloads to
untrusted, customer-controlled URLs. Security-relevant design decisions
(SSRF defense at dial time, AES-256-GCM secret envelope, constant-time HMAC
verification, low-cardinality metrics) are documented in `docs/adr/` as they
land. Known-by-design behaviors — such as at-least-once (not exactly-once)
delivery semantics — are called out there so reporters can focus on real
vulnerabilities rather than documented trade-offs.
