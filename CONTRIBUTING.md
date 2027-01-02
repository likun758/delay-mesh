# Contributing to DelayMesh (trial)

Thank you for your interest. Issues and pull requests are welcome in English or Chinese; code, comments and commit messages are in English.

You do not need to use AI tools. The same standards apply whether you use them or not, and you are responsible for everything you submit.

## What needs what

| Change | How to start |
|---|---|
| Bug fix, documentation, tests | Open a pull request. A bug fix includes a test that fails without it |
| Small feature | Open an issue first, and wait for a maintainer to agree |
| New Sink or storage plugin | Open a plugin proposal. It can live in its own repository or be contributed here |
| Public contracts, storage format, failover | Propose a design first. It is implemented after the design has been reviewed |

Report vulnerabilities as described in [SECURITY.md](SECURITY.md), not in a public issue.

## Set up

1. Install Git, `unzip`, JDK 21 and [yq](https://github.com/mikefarah/yq) 4 (`brew install yq`, for example). Maven is downloaded by the wrapper. Integration tests will also need Docker.
2. Clone your fork and check that everything passes:

   ```bash
   ./scripts/verify.sh
   ```

If the build reports the wrong Java version, set `JAVA_HOME` to a JDK 21 installation.

## Make a change

1. Create a branch from `main`: `fix/<description>` or `feat/<description>`. Branches named `iter/…` are reserved for planned iterations.
2. Follow the rules in [AGENTS.md](AGENTS.md). They apply to people as well.
3. Fix the formatting and run all checks:

   ```bash
   ./mvnw spotless:apply
   ./scripts/verify.sh
   ```

   If it fails, the logs are in `target/verify`. Exit code 2 means that something is missing on your machine, not that your change is wrong.

4. Add an entry under `Unreleased` in [CHANGELOG.md](CHANGELOG.md) if users will notice the change.

## Commit

Sign off every commit:

```bash
git commit -s
```

This adds a `Signed-off-by` line, which certifies that you have the right to submit the change under the project's license, as stated in the [Developer Certificate of Origin](https://developercertificate.org/). Only a person can certify this. An AI tool must not sign off for you; the only exception is a maintainer who has authorized it for their own changes, as described in the [development guide, section 5.4](docs/init/04-ai-development-guide.md#54-ai-的运行权限).

To sign off commits you have already made:

```bash
git rebase --signoff main
```

## Open a pull request

- The title follows [Conventional Commits](https://www.conventionalcommits.org/), for example `fix(router): reject expired ring version`. It becomes the commit message, because pull requests are squashed.
- Keep it to one topic. Split a change of more than about 1,000 lines, unless it is an iteration.
- Fill in the template: what changed, how it was verified, and any known risk.

A maintainer reviews every pull request, except those covered by the authorization in the [development guide, section 5.4](docs/init/04-ai-development-guide.md#54-ai-的运行权限). All checks must pass and all comments must be resolved before it is merged.

## License

Contributions are licensed under the [Apache License 2.0](LICENSE).
