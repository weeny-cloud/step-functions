# Security

Report suspected security issues privately to the repository maintainers. Include the affected version, configuration, and a reproduction with disposable inputs. Keep live credentials, task tokens and workflow data out of issue reports.

Treat cluster peer endpoints and data directories as privileged. Separate SDK and peer credentials, restrict the peer listener to the trusted network, use TLS for remote requests, and keep config and backups readable only by operators. [Operations](docs/operations.md)
