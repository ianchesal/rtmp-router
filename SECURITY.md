# Security Policy

## Supported Versions

Only the latest release is supported with security fixes.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Report vulnerabilities privately via [GitHub's private vulnerability reporting](https://github.com/ianchesal/rtmp-router/security/advisories/new).

Include:
- A description of the vulnerability and its potential impact
- Steps to reproduce, without real stream keys
- Any suggested remediation, if you have one

I'll acknowledge receipt within 7 days and aim to release a fix within 30 days for confirmed issues.

## Scope

This project runs on a private home network, or on an AWS server which is only
reachable over Tailscale (`deploy/aws`). It is not intended for public internet
exposure. Never expose the RTMP ingest port (1935) or the API port
(8080 in the container, 8088 on the host by default) to the internet.

- **API, status page and `/metrics`:** no authentication, by design. Anyone who
  can reach the port can read status, switch destinations and reload the
  config. A POST whose `Origin` names another host is rejected, but that is not
  protection against DNS rebinding.
- **RTMP ingest:** protected by the ingest key, but unencrypted, so the key
  crosses the network in the clear, unless that network encrypts it, as
  Tailscale does.
- **`deploy/aws`:** any way to reach the server other than Tailscale or the
  emergency console, or for the server to reach the tailnet, is a
  vulnerability. So is a stream key in Terraform's state, cloud-init, output or
  a command line.
- **Stream keys** come from environment variables or key files, never from
  `config.toml`. A key that shows up in logs, errors, API responses, `/metrics`
  or the status page is a vulnerability: please report it.
- **`--capture-ingest` files** contain the ingest key. Use a throwaway key when
  recording one, and don't attach captures made with a real key to a report.
