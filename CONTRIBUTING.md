# Contributing to the Ridestack emulator

Thanks for helping. Bug reports, ideas, documentation and code are all welcome.

## Before you start

- **A bug or an idea**: open an [issue](https://github.com/a2dev-fr/ridestack-emulator/issues). For a bug, say which version of the emulator, which SDK and version (`Azure.Messaging.ServiceBus`, `@azure/service-bus`…), what your code did, what you expected and what happened. The emulator's log helps (`RUST_LOG=busrider_emulator=debug`).
- **A security vulnerability**: never in an issue. Report it privately from the [Security tab](https://github.com/a2dev-fr/ridestack-emulator/security/advisories/new), or write to **security@ridestack.dev**.
- **A large change** (a new protocol feature, a change to how data is stored): open an issue first, so we agree on the approach before you spend time on it.
- **Something in the Ridestack app** rather than the emulator: [a2dev-fr/ridestack](https://github.com/a2dev-fr/ridestack).

## Make the change

- Keep each pull request to one change, with a title that says what it does.
- Follow the code around you, and the behaviour of Azure Service Bus: the emulator answers what the official SDKs expect (see [What the SDKs expect](README.md#what-the-sdks-expect)).
- Add a unit test for what you change, and a step to the SDK smokes (`tests/sdk-smoke`) when an SDK sees the difference.

Before you push:

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

The SDK smokes (Node.js and .NET) are described in [Tests](README.md#tests); CI runs them on every pull request.

## Sign off your commits (DCO)

The emulator uses the [Developer Certificate of Origin](DCO) (DCO), as Linux and Git do. Signing off a commit certifies that you wrote it, or otherwise have the right to submit it under the project's licenses. There is nothing to sign beforehand.

Add a `Signed-off-by` line to every commit, with your real name and an email you use:

```bash
git commit -s -m "Explain what the change does"
```

which adds:

```text
Signed-off-by: Your Name <you@example.com>
```

Forgot it? `git commit --amend -s` signs the last commit, and `git rebase --signoff main` signs all the commits of your branch. A check on each pull request tells you when a commit lacks it.

## License of your contribution

The emulator is licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option. Unless you explicitly state otherwise, any contribution you submit for inclusion is dual licensed the same way, without any additional terms or conditions. You keep the copyright on what you wrote.
