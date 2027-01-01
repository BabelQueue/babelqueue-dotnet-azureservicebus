# Changelog

All notable changes to `BabelQueue.AzureServiceBus` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this package adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.4.1] - 2026-12-29

Metadata only: no source, behaviour, dependency or wire change (`schema_version` stays 1).

### Changed

- Package description and tags, and the README opening, now use the canonical BabelQueue definition.
- Vendored conformance suite updated to v1.13.0 (tests only; no source or wire change, `schema_version` stays 1). The conformance runner no longer reads the removed `expect.outcome_no_writer` (no 1.13.0 row carries it). CI pins `BQ_CONFORMANCE_VERSION` to 1.13.0; the `fetch.sh` sha256 (`BQ_FETCH_SH_SHA256`) is unchanged, the 1.13.0 script is byte-identical.

## [1.4.0] - 2026-12-08

### Fixed

- **A lone UTF-16 surrogate escape anywhere in a body is poison and no longer ends the consume loop (ADR-0045).** A body with an unpaired surrogate escape (`"\ud800"`) in any string or member name, wherever it sits (`data`, `job`, `trace_id`, `meta`, an unknown or forbidden member such as `timestamp`, a `urn` alias next to a `job`, inside a nested array), is poison. Where `EnvelopeCodec.Decode` reads the string it threw an `InvalidOperationException` out of `AsbConsumer.PollAsync` (and `RunAsync`, which catches nothing): the loop died and the message stayed locked and unsettled. Where Decode does not read it (an unknown or forbidden member, a `urn` next to a `job`) the body was handed to the handler. The consumer now also asks the core `BodyVerdict` (which reads every string and member name) for a body Decode accepted. It takes the poison route of any non-conformant body (ADR-0037 decision 2): the handler is never called, `OnError` is told, and with a `DeadLetterSender` the body is written unchanged in the ADR-0035 wrapper (`raw` is the body text, no `raw_encoding`, `dead_letter.reason: "poison"`) to `<queue>.dlq` and completed; with no sender it is abandoned to the broker's native mechanism (`MaxDeliveryCount`, then `$DeadLetterQueue`), as every poison body is. A valid surrogate pair is still delivered. Nothing changes on the wire (`schema_version` stays `1`); no new `BabelQueue.Core` requirement (`BodyVerdict` ships in 1.14.0).

### Changed

- **Bodies the contract classifies as poison are now poison (behaviour change, hence a MINOR).** Besides the lone surrogate rule above, the consumer now applies the core `BodyVerdict` (the `identity_verdict` rules of ADR-0036 decision 4, locked by the conformance suite) to every body `EnvelopeCodec.Decode` accepts. A body that used to reach the handler but that the contract calls poison is now poison and takes the poison route: the handler is never called; with a `DeadLetterSender` the ADR-0035 record is written to `<queue>.dlq` and the message completed, with none it is abandoned to the broker's native mechanism (`MaxDeliveryCount`, then `$DeadLetterQueue`) like every other poison body. Concretely: a known member of the wrong JSON type (`attempts` as a string or a non-integer number, `"1"` or `1.0`; `meta.created_at` as a string such as an ISO date; `meta.queue` as a number; `dead_letter` that is not an object or `dead_letter.failed_at` that is not an integer), a number in `data` that is not a finite double (`1e400`), and a repeated known member with a wrongly typed occurrence (`"trace_id":5` before `"trace_id":"t"`). A producer that writes these members loosely will find its messages in the dead-letter path after the upgrade instead of in the handler; fix the producer. The Kafka transport already behaved this way.

## [1.3.0] - 2026-11-11

### Added

- **`AsbPublisher.PublishEnvelopeAsync(envelope, headers, ...)`.** Sends an already-built `Envelope` exactly as given, with `delay` and the §4 projection and the optional out-of-band `headers`, and returns `meta.id`. Use it as the `send` callback of `Telemetry.PublishAsync(..., headers, env => publisher.PublishEnvelopeAsync(env, headers), queue)`: the producer span's `messaging.message.id` was the `meta.id` of the envelope `Telemetry` built, while `PublishWithHeadersAsync(urn, data, ...)` rebuilt a different one, so the span id never matched the wire. Now it does. `PublishWithHeadersAsync` and `PublishAsync` delegate to it; their behaviour is unchanged. Envelope unchanged (`schema_version` stays `1`); no new `BabelQueue.Core` requirement.

## [1.2.0] - 2026-11-03

### Added

- **Dead-letter observer (ADR-0039 section 5.1).** `AsbConsumerOptions.DeadLetterObserver` takes the core's optional `BabelQueue.IDeadLetterObserver` (needs a `BabelQueue.Core` that ships it). `AsbConsumer` calls it once per dead-letter the SDK itself carried out: a record written through `DeadLetterSender` (a poison body with `Reason` `poison`, or a raw schema-version-gated body with an empty `Reason`), and the SDK-initiated native `DeadLetterMessageAsync` of a schema-version-gated message when no sender is set (empty `DeadLetterQueue` and `Reason`), after the call succeeded. It is not called when the write or the native call fails, when the broker dead-letters on its own (`MaxDeliveryCount`), or for a poison body with no sender (which is only abandoned). The call goes through `DeadLetterObservers.NotifySafely`, so an observer exception is caught and logged and never changes the settle outcome. Without an observer nothing changes. Envelope unchanged (`schema_version` stays 1).
- **W3C `traceparent` propagation (ADR-0028).** `AsbPublisher.PublishWithHeadersAsync(urn, data, headers, traceId, delay)` overlays an out-of-band header carrier (e.g. the one `Telemetry.PublishAsync(..., headers, ...)` fills from the producer span) as string `ApplicationProperties`, **beside** the frozen envelope and the `bq-` / `bq_` contract projection, never inside the body. The transport-owned `bq-*` properties (including `bq-attempts` and `bq-delay`) are always dropped from the carrier (parity with the Go reference), keys already present are never overwritten and empty keys/values are skipped; a `null`/empty carrier is identical to `PublishAsync`.
- `AsbTraceHeaders.Extract(...)`: surfaces a received message's application properties as a flat map to hand to `Telemetry.Wrap(handler, headers)`, so the consumer span becomes a true child of the producer span. The transport-owned contract keys are left out of the map, so it can be handed back to `PublishWithHeadersAsync` safely. With no `traceparent` the core falls back to the v0.1 `trace_id` mapping. The `BabelHandler` signature is unchanged; call `AsbTraceHeaders.Extract(message)` inside the handler.
- Envelope unchanged (`schema_version` stays 1); additive, no wire change.

### Changed

- `BabelQueue.Core` dependency raised from `1.13.0` to `1.14.0` (`IDeadLetterObserver`).

## [1.1.0] - 2026-10-26

Implements ADR-0037 decisions 1 and 2. The envelope stays at `schema_version: 1`; every change is a consumer-side settle
decision. Ships as a **MINOR**.

### Added

- `AsbConsumerOptions.DeadLetterSender` (a `ServiceBusSender` on `<queue>.dlq`, opt-in): turns BabelQueue dead-lettering on.
  With it set, a poison body is written as the ADR-0035 record (`reason: "poison"`) and a `bq-schema-version`-gated message
  as the raw incoming body (no `dead_letter` block), each on its first delivery, and `Complete`d after the write; a failed
  write `Abandon`s the message and is reported.
- `AsbConsumerOptions.Queue`: the consumer's queue name for `dead_letter.original_queue` of a poison record (default: the
  receiver entity path, else the sender path without `.dlq`).

### Changed

- **Behaviour change (with `DeadLetterSender` set): a poison body is dead-lettered at its first delivery.** Before, it was
  abandoned until `MaxDeliveryCount` moved it to the native sub-queue. It is written via `BabelQueue.Core`'s `PoisonRecord`
  (a strict JSON object is spliced byte for byte, anything else is wrapped as `raw`, base64 for invalid UTF-8) and is
  never handed to a handler. Invalid UTF-8 is now poison (before, it was decoded leniently).
- **Behaviour change (with `DeadLetterSender` set): a gated message goes to `<queue>.dlq` raw.** Before, it was dead-lettered
  to the native `$DeadLetterQueue`. With no `DeadLetterSender` it is still dead-lettered explicitly to the native sub-queue
  (reason "unsupported schema version"), and a poison body is still abandoned (unchanged).
- The `OnUnknownUrn` callback applies to an unknown URN only; this consumer has no strategy option and behaves as `fail` for a
  poison or gated message (ADR-0037 "Configured strategy only").
- `BabelQueue.Core` dependency raised from `1.0.0` to `1.13.0` (`PoisonRecord`).
- Vendored conformance suite updated to v1.8.0; CI pins v1.8.0. The runners cover the `poison_dlq` and `version_gate_asb`
  sections (rows with an `on_unknown_urn` value other than `fail` are not asserted: the consumer has no strategy option,
  ADR-0037).
- CI pins the `fetch.sh` it downloads by sha256 (`BQ_FETCH_SH_SHA256`) before running it.

## [1.0.1] - 2026-10-10

### Fixed
- `AsbConsumer` now checks the `bq-schema-version` application property **before** decoding the body (§4.7). An unsupported value is dead-lettered explicitly (`DeadLetterMessageAsync`, reason "unsupported schema version") without decoding and without abandoning. The string `"1"` and any integral AMQP type with value `1` are accepted (producers write integer `1`); absent or blank (empty / ASCII whitespace) falls through to the normal decode. The rejected value is echoed truncated to 64 characters (`...` appended) so an oversized value cannot make `DeadLetterMessageAsync` throw. No public API change.

## [1.0.0] - 2026-06-13

### Added
- Initial release. An Azure Service Bus transport on `BabelQueue.Core` +
  `Azure.Messaging.ServiceBus`: `AsbPublisher` (canonical-envelope send with the §4 native
  projection — `Subject` = URN, `CorrelationId` = `trace_id`, `MessageId` = `meta.id`, plus
  `bq-schema-version`/`bq-source-lang`/`bq-created-at` `ApplicationProperties`; native
  `ScheduledEnqueueTime` for delays) and `AsbConsumer` (PeekLock receive → URN-routed
  `BabelHandler`s → `Complete`; a throwing handler `Abandon`s for at-least-once redelivery;
  `attempts` reconciled to the broker-authoritative `DeliveryCount − 1`; `OnError`/
  `OnUnknownUrn` hooks). `net8.0`, Roslyn analyzers (latest-recommended, warnings-as-errors);
  13 xUnit tests run against a Moq-mocked sender/receiver (no Azure, no network). The envelope
  is unchanged (`schema_version: 1`); Azure Service Bus is purely additive.
