# Security policy

Report vulnerabilities through GitHub Private Vulnerability Reporting on
[redkern/node-red-kafka](https://github.com/redkern/node-red-kafka/security) or to security@redkern.com.
Do not open a public issue for an unpatched vulnerability. For general support, use GitHub issues or support@redkern.com.

Supported versions: the latest 1.x release.

Secrets handled by the palette (SASL password, TLS key and passphrase, PEM contents, Schema Registry
password, the optional metrics token) live only in Node-RED credentials or environment variables, are
redacted from logs, `done(err)` and `msg.error`, and never appear in the flow export.
