# Security

The product deployment binds HTTP and MQTT to localhost. Use it through the local machine or authenticated host tunnels. Configure HTTPS, MQTT TLS, trusted origins, and deployment-specific network controls before publishing network listeners.

Owner setup uses a host-issued code valid for fifteen minutes. Codes, passwords, HTTP tokens, MQTT passwords, sessions, and backups containing them should be kept private. A replacement setup code invalidates the previous code. Device HTTP and MQTT credentials can be rotated from the owner console.

To report a vulnerability, use the repository's private GitHub vulnerability reporting feature if it is enabled. If it is unavailable, contact the repository owner through their GitHub profile to arrange a private report before posting exploit details. Include affected revision, prerequisites, and reproduction steps.

Report only synthetic device and location data in public issues.
