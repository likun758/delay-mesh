# Governance

## Maintainers

| Maintainer | Role |
|---|---|
| [@likun758](https://github.com/likun758) | Project lead |

Maintainers review and merge changes, approve designs and specs, make releases and handle security reports.

## Decisions

- Ordinary changes are decided in the pull request. One maintainer's approval is enough; while there is only one maintainer, their own changes follow the [review rules for a single maintainer](docs/init/04-ai-development-guide.md#63-合并条件).
- Changes to the scope, public contracts, storage format or failover need a written reason in an issue or pull request before they are accepted. From 1.0 on, they also stay open for comment for at least 7 days. Urgent security fixes may skip the waiting period; the reasons are published afterwards.
- We look for agreement first. If there is none, the project lead decides and records the reasons. Once there are three or more maintainers, they vote instead, and a simple majority decides.

## Becoming a maintainer

A contributor can be nominated by a maintainer, or ask to be considered, after:

- several substantial contributions that were merged;
- helpful reviews or support for other contributors;
- showing that they know the architecture rules and care about compatibility.

All current maintainers must agree. A maintainer may step down at any time.

## Changing this document

Open a pull request. It follows the same process as a change to the public contracts.

<!-- Trial: this commit is not signed off. -->
