attnx 0.1.0, the first release.

- **A new version releases itself.** When a landing raises `version` in `Cargo.toml` and the gate passes in CI, CI builds the program for Linux and macOS on x86-64 and arm64, starts each one, and publishes them with `attnx.json`: the version, the protocol, and the address and digest of each archive. attn will read that file and move to new releases by itself.
- **Taking a release back:** mark it as a pre-release on GitHub. The one before is then the latest again.
- **Sessions outlive releases.** Because programs update by themselves, a session of 0.1.0, cut off in the middle of a program, is now a test case that every later attnx has to continue.

Checked here: both Linux programs build and need glibc 2.28 at most, the amd64 one starts, and the release script writes the right file with a stand-in for `gh`. The macOS builds and the publishing run for the first time in CI after this landing.
