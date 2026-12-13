# Windlet.Memorising: the rules every change is held to

Windlet.Memorising records the memories behind each issue's change in a workspace. How a change gets from a requirement
to production is the workspace's lifecycle,
[`Windlet.Api/SDLC.md`](https://git.dotquant.io/amarcode-studios/Windlet.Api/src/branch/main/SDLC.md); these are this repository's own
rules, and what its reviewer reads with it.

## Design rules

- It is the processing-component kind in `Windlet.Api/ARCHITECTURE.md`: it consumes `sbq-windlet-memorising`, decides on
  its aggregate and appends events under `WindletMemorising-*`. It reads no read model, calls nothing, keeps no clock and
  sends no command. What happens after a memory is recorded is the Synchroniser's and the edge's.
- One stream per workspace and issue. Everything a decision needs (which memories are live, what supersedes what, what
  was told back) is on that stream; a decision never reads another.
- A memory is immutable. A correction is a new memory naming the old one in `Supersedes`; `forget` retires one and closes
  its chain. The same command sent again changes nothing.
- What only the aggregate can see is told back as `MemoryRefusedV1`, bounded: once per attempt, at most ten between two
  accepted commands. The aggregate decides the text rules (content and reason cleaned and bounded) and a `forget` that
  hits nothing; a command only maps. What the schema can say is the schema's, and a payload it refuses is dead-lettered. The attempt is
  kept as a hash; refused content never lands on a stream.
- Who sent a command is metadata, lifted by the Worker; an event never has a sender field.
- Text from a person or an agent is hostile: NFC, control characters and the BOM dropped, trimmed, measured in text
  elements as the edge counts them. Content that is only a date is refused, since the read model's index would take the
  field for a date.
- Events stay readable by the C# components and the Synchroniser: PascalCase JSON, `EventClrTypeName`
  `Domain.Events.<Event>, Domain`, the metadata keys the C# mappers stamp. A new event is a new `V`, never a changed one.
- Faults: a message fault is dead-lettered, never replayed; a host fault leaves the message queued, takes nothing after
  it and stops the process. A new error from the store is placed in `Fault::from` with a test.
- Content and a refused value never reach a log. Every line written for a command carries its log scope.
- Settings come from the environment, by the keys every Windlet component uses; a missing one stops it at start, naming
  it. A limit is a rule of the domain, stated in the README and the schema, never a hidden setting.
- `crates/component` holds nothing of this component's domain: it is what any Rust processing component runs on, and
  moves to a shared crate as it is when a second one needs it.
- The schemas in `crates/memorising/schemas` are the edge's: a change to one is made in Windlet.Api's catalogue in the
  same piece of work.
- These instructions and the README state the current rule, not its history; the history is in git.

## Build

- Tests first where one applies. Tests drive the real Worker with CloudEvents built from
  `crates/memorising/payload-samples`, on Evento's in-memory store.
- `scripts/gate.sh` runs `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test` and a release
  build, and ends in `GATE GREEN` or `GATE RED`; nothing else is a pass.
- Doc comments say why a rule holds; the README, this file and the tests' names carry the rest.
