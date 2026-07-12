# Security Policy

## Supported Versions

Security fixes are handled on the main development line unless release branches are introduced later.

## Reporting A Vulnerability

Please do not open a public issue for sensitive vulnerabilities.

Report security issues through GitHub's private vulnerability reporting if enabled for the repository, or contact the maintainers privately.

Include:

- A description of the issue
- A minimal reproduction if possible
- Potential impact
- Affected versions or commits

## Scope

Security-sensitive areas include:

- Data loss behavior
- Durable queue acknowledgement behavior
- Panic or crash paths triggered by untrusted input
- Race conditions that can corrupt data
- Leaks of sensitive payload data through errors or logs

Core library code should return errors instead of logging payload data.
