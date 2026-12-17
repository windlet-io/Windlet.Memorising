# Windlet.Memorising

The memories behind each issue's change: what was reasoned, what was dropped and why, what a review found, and the
lessons learnt. Agents record them in a workspace as they work, and read them back by issue, project, kind or tag
(Windlet.Ui#277). One workspace serves every platform it works on (Windlet, DotQuant, Sudio, windlet-node, SoccerSquad,
Remundo); `Project` keeps them apart.

It is a processing component (`Windlet.Api/ARCHITECTURE.md`), the first written in Rust. It only records: no clock, no
model call, no search. The Synchroniser projects the memories into the read model, and the edge's `recall-memories`
reads them back.

## Commands

The edge validates each against its schema, `crates/memorising/schemas/<name>/1.0/schema.json` (the same files the API
serves), and routes it to `sbq-windlet-memorising`. Both are sent on a workspace's route; the edge writes the workspace
into `TenantId`.

| Command | What it does | Events |
|---|---|---|
| `remember` | Records one memory of an issue: `MemoryId` (a new lowercase UUID), `Project`, `Issue` (its https URL), `Change` (commit or pull request URLs, each naming its repository; never a bare SHA), `Kind` (`reasoning`, `dropped`, `review`, `lesson`), `Content` (at most 4,000 characters, Markdown kept), `Tags`, and `Supersedes`, the live memory of the same issue it corrects. | `MemoryRememberedV1`, or `MemoryRefusedV1` |
| `forget` | Retires one memory of an issue, with a one-line `Reason`; the supersession chain closes over it. | `MemoryForgottenV1`, or `MemoryRefusedV1` |

A memory is immutable. The same memory sent again changes nothing; another content under a used `MemoryId`, a
`Supersedes` that names no live memory of the issue, content over the bound, a `forget` of a memory the issue never had
(an issue nothing was remembered on included) or a `Reason` out of bounds is told back as `MemoryRefusedV1`, once per
attempt and at most ten times between two accepted commands, the tenth saying it is the last. A forgotten `MemoryId` is
never used again, and a `forget` of one already forgotten changes nothing.

Who sent a command is never a field: the edge writes it on the payload and the Worker lifts it into every event's
metadata (`sender-id`, `sender-kind`, and for an agent `sender-key` and `sender-key-label`).

## Streams

One stream per workspace and issue, `WindletMemorising-Memorising-{key}`, where `{key}` is a name-based UUID (v5, in
Windlet's commands namespace) of the workspace and the issue's URL, both read without regard to case. A memory and the
one it supersedes are therefore always decided together, and no workspace reads another's.

The events are written with [Evento.Rust](https://github.com/riccardone/Evento.Rust) (`evento-kurrent`) exactly as the C#
components write theirs: PascalCase JSON, `$correlationId` (the stream's key) and `EventClrTypeName`
(`Domain.Events.<Event>, Domain`) in the metadata, with `source`, `$applies`, `cloudrequest-id`, `schema`,
`content-type`, `command-type` and `tenant-id`.

## Layout

- `crates/component` (`windlet-component`): what any Rust processing component runs on, free of this one's domain. A
  `Command` per command (its schema, its aggregate, how it decides) registered on the `Worker`, which checks the
  CloudEvent's source, schema and content type, lifts the sender, validates the payload against the schema, maps it,
  loads or starts the aggregate, decides, saves and logs each event. The `host` consumes the queue. `telemetry` writes
  the console and, where configured, ships logs and traces. It becomes a shared crate when a second component needs it.
- `crates/memorising` (`windlet-memorising`): the domain (`Memorising` aggregate, events, text rules), the commands,
  their schemas, the payload samples and the binary.

## Faults

- A message fault (not a CloudEvent, another source, an unknown schema, a payload the schema refuses, a sender the edge
  never writes, a deleted stream) is dead-lettered to `sbq-windlet-memorising-dlq` through
  `dlx-sbq-windlet-memorising`, with its reason in the log on one line, naming the field and never its value nor a
  property the schema does not name. A string's length (the sender's fields too) is counted in
  text elements, as the edge counts it, so the Worker never refuses what the edge took. A dead-lettered message is never
  replayed.
- A host fault (the store does not answer, refuses the credentials, or the stream changed under the write) leaves the
  message queued, takes no message after it, and stops the process with exit code 1; the restarted host takes it
  again.
- A broker that goes away is reconnected to every 5 seconds.

## Settings

From the environment, the keys every Windlet component uses. The component stops at start, naming what is missing.

| Key | Default | What |
|---|---|---|
| `EVENTSTORE_LINK` | required | KurrentDB connection string; a client certificate goes in it as `userCertFile` and `userKeyFile` |
| `BUS_LINK` | required | RabbitMQ link; a path of `/` alone is the default vhost `/`, as the C# components' client reads it |
| `QUEUE_NAME` | `sbq-windlet-memorising` | the queue the edge routes `remember` and `forget` to |
| `EVENT_CATEGORY` | `WindletMemorising` | the streams' category |
| `CLOUD_REQUEST_SOURCE` | `memorising` | the CloudEvent `Source` taken, the schemas' `x-source` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | where set, logs and traces ship over OTLP (HTTP); unset, nothing ships |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | | the name and `service.namespace=windlet` on what ships |
| `RUST_LOG` | the component's lines, the libraries' errors | the console filter |

## Logs and traces

One readable line per event on the console. Each command is handled in a span that is its log scope: every line written
for it carries `windlet.commandType`, `windlet.cloudEventId` and `windlet.correlationId` (the payload's `CorrelationId`,
else the stream's key), errors included, on the console and in the log store. Where traces ship, the span is
`command.process <Type>`, a child of the message's `traceparent`, and each event's metadata carries the `traceparent`
that wrote it. Content is never logged.

## Run

```powershell
$env:EVENTSTORE_LINK = 'esdb://admin:changeit@127.0.0.1:2113?tls=false'; $env:BUS_LINK = 'amqp://127.0.0.1'; cargo run
```

## Gate

`scripts/gate.sh` runs `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test` and a
release build, and ends in `GATE GREEN` or `GATE RED`. The tests drive the real Worker with CloudEvents built from
`crates/memorising/payload-samples`, on Evento's in-memory store, which keeps what KurrentDB would.
