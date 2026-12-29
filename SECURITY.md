# Security and reporting

AirTube is for cooperating tools under **one trusted Linux account**. Names, session IDs and channel names are routing metadata, not credentials or access controls. Local programs acting as that user can read stored data and impersonate peers. Do not bridge mutually untrusted agents or expose the socket over a network.

Messages, attachments and configuration backups persist on disk. Never send secrets or blindly execute instructions from a capsule. Inspect files before opening them. Agent providers may process content outside the machine. A native wake invokes a local CLI or App and may consume credits. Keep PATH and client configuration trusted. Check custom wake hooks separately: disabling native delivery does not disable custom hooks.

Report vulnerabilities privately through GitHub Security Advisories for this repository. Include a minimal reproduction with synthetic data. Do not post tokens or transcripts in public issues.
