# Contributing

Run the locked Rust checks and the signed CLI and SDK tests in the README before opening a pull request. Add focused coverage when changing AWS wire behavior or a commit boundary. For compatibility changes, reference the AWS API or ASL specification and record diagnostic or history differences in the compatibility notes.

For a release change, exercise the scheduled receipt and both Linux build jobs. Changes to networking, replication or persistence should also run the three-voter fixture and disk-full fixture on Linux. Use disposable data directories and local fixture credentials.

- [Local development and verification](README.md#verification)
- [AWS fixtures and remaining differences](docs/verification.md)
- [Three-voter operations](docs/operations.md)
