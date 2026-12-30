# zzest worked example: discovery of a joining reader

Historical design example, 2026-10-02. For runnable TOML use
[discovery-join](../scenarios/discovery-join.toml) with its
[resource library](../scenarios/discovery-resources.toml).
The draft below illustrates the original proposal. This example
does not decide the complete v1 mutation scope or promise standard import support.
See the [v1 implementation specification](zzest-v1-spec.md) for the consolidated
release scope and protocol contracts; it takes precedence over preliminary wording here.

## Question and topology

How does an established population of N reliable writers affect discovery and
reliable readiness when J new reader participants join? How quickly do surviving
writers observe those readers leaving?

Start with N writer processes and one observer process. Each writer owns one
participant, publisher, and writer. The observer owns one participant, subscriber,
and reader. All endpoints use the same topic/type, domain ID, and compatible QoS.
The observer provides an initial matching/readiness condition before new readers
join. It stays alive throughout; the existing writer population is never rebuilt.

J additional worker processes are already running and configured, but have created
no candidate DDS entities. Each creates one reader participant during `join`.
Prelaunching separates process startup from DDS discovery. A later cold-process
variant can deliberately include process launch, compilation never being timed.

The concrete example uses N=16 and J=1 on two hosts. The host labels below are
bindings supplied at run time, not machine names embedded in the application model.
The same scenario can bind both labels to one host for a separately labelled local
experiment. The stable control plane is established before measurement begins.

| State | Writers | Observer readers | Joining readers | Expected writer-reader associations |
|---|---:|---:|---:|---:|
| `establish` / `baseline` | N | 1 | 0 | N |
| `join` / `expanded` | N | 1 | J | N × (1 + J) |
| `leave` / `recovery` | N | 1 | 0 | N |

An association is one writer-reader pair; its two endpoints may report it at
different times. Do not count the two observations as two associations. For N=16,
J=1, the association count is 16 -> 32 -> 16; candidate participant count is
17 -> 18 -> 17. DDS participant discovery also occurs among same-role processes,
even where their user endpoints cannot match. Keep those observations separate.

There are no application writes during this experiment. Reliable RTPS handshake
traffic is allowed and is part of what we measure. First-data delivery belongs in
a separately labelled follow-up variant so it cannot perturb discovery unnoticed.

## Reusable DDS resource definitions

Proposed file `discovery-resources.toml`:

```toml
schema_version = 1

[qos_library.Discovery.qos_profile.ReliableVolatile.datawriter_qos.reliability]
kind = "RELIABLE_RELIABILITY_QOS"

[qos_library.Discovery.qos_profile.ReliableVolatile.datareader_qos.reliability]
kind = "RELIABLE_RELIABILITY_QOS"

[qos_library.Discovery.qos_profile.ReliableVolatile.datawriter_qos.durability]
kind = "VOLATILE_DURABILITY_QOS"

[qos_library.Discovery.qos_profile.ReliableVolatile.datareader_qos.durability]
kind = "VOLATILE_DURABILITY_QOS"

[domain_library.Discovery.domain.Test]
domain_id = 42 # Default; zzest explicitly binds a reserved ID for each run.

[domain_library.Discovery.domain.Test.register_type.Probe]
type_ref = "zzest_types::Probe"

[domain_library.Discovery.domain.Test.topic.Announcement]
register_type_ref = "Probe"

[application_library.Discovery.application.Writer.domain_participant.main]
domain_ref = "Discovery::Test"

[application_library.Discovery.application.Writer.domain_participant.main.publisher.pub.data_writer.endpoint]
topic_ref = "Announcement"

[application_library.Discovery.application.Writer.domain_participant.main.publisher.pub.data_writer.endpoint.datawriter_qos]
base_name = "Discovery::ReliableVolatile"

[application_library.Discovery.application.Reader.domain_participant.main]
domain_ref = "Discovery::Test"

[application_library.Discovery.application.Reader.domain_participant.main.subscriber.sub.data_reader.endpoint]
topic_ref = "Announcement"

[application_library.Discovery.application.Reader.domain_participant.main.subscriber.sub.data_reader.endpoint.datareader_qos]
base_name = "Discovery::ReliableVolatile"
```

The leaf names and resource references intentionally track DDS terminology; this
TOML spelling is a zzest proposal, not an OMG-defined TOML mapping. Named table keys
supply object names. `zzest_types::Probe` is a keyless IDL struct with one unsigned
32-bit member, supplied in a versioned type bundle generated with zidl. A reference
requires that bundle; it is not itself an XML/JSON type definition. Export/import
must resolve or carry the corresponding standard type representation explicitly.

Both reader roles use the same reusable application definition. Nothing in that
definition says "observer", "joiner", "state", "worker", or "benchmark". The
resource file supplies no vendor transport tuning; the resolved run additionally
records the candidate runtime configuration and defaults used for every process.

## Experiment and placement

Proposed file `discovery-join.toml`, referring to the resource file above:

```toml
schema_version = 1
name = "discovery-join"
resource_files = ["discovery-resources.toml"]
state_order = ["establish", "baseline", "join", "expanded", "leave", "recovery"]

[run]
timeout = "120s"
repetitions = 5
seed = 42

[domain_bindings."Discovery::Test"]
allocation = "reserved_per_run"

[roles.writers]
application_ref = "Discovery::Writer"
count = 16
node = "population"
processes = "one_per_instance"
initial_entities = "absent"

[roles.observer]
application_ref = "Discovery::Reader"
count = 1
node = "arrival"
processes = "one_per_instance"
initial_entities = "absent"

[roles.joiners]
application_ref = "Discovery::Reader"
count = 1
node = "arrival"
processes = "one_per_instance"
initial_entities = "absent"

[measurement]
clock = "local_monotonic"
distributions = ["match_observation", "all_expected_matches", "reliable_ready"]
retain_event_timestamps = true
event_buffer_bytes_per_worker = 1048576
resource_sample_period = "1s"

[states.establish]
members = ["writers", "observer"]
entry = [{ operation = "create_and_enable", roles = ["writers", "observer"] }]
completion = "expected_graph_ready"
timeout = "30s"
measure_entry = true

[states.baseline]
members = ["writers", "observer"]
completion = "duration"
duration = "2s"
timeout = "5s"

[states.join]
members = ["writers", "observer", "joiners"]
entry = [{ operation = "create_and_enable", roles = ["joiners"] }]
completion = "expected_graph_ready"
timeout = "30s"
measure_entry = true

[states.expanded]
members = ["writers", "observer", "joiners"]
completion = "duration"
duration = "2s"
timeout = "5s"

[states.leave]
members = ["writers", "observer", "joiners"]
entry = [{ operation = "delete_application_entities", roles = ["joiners"] }]
completion = "expected_graph_remaining"
timeout = "30s"
measure_entry = true

[states.recovery]
members = ["writers", "observer"]
completion = "duration"
duration = "2s"
timeout = "5s"
```

These finite durations are observation windows, not guessed discovery sleeps.
Match/readiness states finish as soon as their conditions hold. Each repetition is
a fresh run with fresh process/entity identities; reusing the graph between
repetitions is a different experiment. The planner expands counts before launch,
assigns per-instance IDs, and archives the resulting concrete graph and placement.
Only explicit scalar overrides (e.g. writer count) are needed for an initial sweep;
this example introduces no expression language. Five repetitions are an example,
not a statistical sufficiency requirement.

## Required execution semantics

1. Prelaunch/configure all workers and verify state/operation capabilities. Allocate
   a domain from a coordinated pool; a partition alone would not isolate participant
   discovery. Concurrent runs must not share the reserved candidate domain on the
   same discovery network. This is distinct from the stable control domain.
2. Prepare each state without creating/deleting candidate entities. Establish an
   observation-ready barrier before allowing mutating roles to act. Observers record
   their local boundary and start collecting before they acknowledge being armed.
   A joiner creates entities only after this barrier. No endpoint-level events need
   to travel over the control channel during the measurement.
3. `create_and_enable` expands to ordered participant/type/topic/container/endpoint
   creation using the worker's supported enable semantics. Record construction and
   actual enable/announcement boundaries separately. Do not assume a disabled
   participant permits all desired preparation without verifying candidate behavior.
4. Expected pairs are derived from the explicitly supported matching rules and
   instantiated graph. This example has one topic/type and compatible fixed QoS, so
   no general QoS/filter inference engine is needed. Require observations at both
   ends plus writer-side reliable readiness for all required pairs. Already-ready
   persistent pairs satisfy the current graph; never fabricate new latency samples
   for them. Unexpected peers, missing peers, and match loss are recorded explicitly.
5. `delete_application_entities` gracefully tears down the joiners' graphs, leaving
   their processes alive to acknowledge/report. `expected_graph_remaining` requires
   successful local deletion, loss of the specified joiner matches at surviving
   endpoints, and preservation of observer matches. Participant lease expiry and
   crash/failure detection are separate experiments, not synonyms for this condition.
6. Stage failure/timeout produces an incomplete or failed result with missing
   identities and surviving local artifacts, then bounded cleanup. No implicit retry
   inside a repetition and no progression as if the barrier had succeeded.

Peer identity is a prerequisite for claims about the exact graph. Audit whether
built-in topics/handles expose enough mapping from runtime GUIDs to planned endpoints.
Gather identity registration outside the measured interval where possible; correlate
locally recorded events after the fact when new GUIDs arise during entry. Count-based
online completion can be provisional only: post-run identity reconciliation must
validate it before an exact-graph result is considered valid. Inability to resolve
identities is an explicit instrumentation limitation, not proof of correct matching.

## Measurements and interpretation

Record run/state/occurrence, process, entity generation, remote identity, event kind,
and local monotonic timestamp. Buffer limits are explicit; overflow invalidates
affected event-distribution claims while preserving whatever counters remain valid.

| Result | Timing origin / meaning |
|---|---|
| Joiner entity creation/enable | Local operation entry to actual local milestones |
| Joiner first/all writer matches | Local reader enable to first/final expected match |
| Incumbent observation of a joiner | Local observation-window start to match event |
| Reliable readiness | Writer-local boundary to readiness callback, separately from matching |
| Unmatching after departure | Survivor-local leave observation boundary to specified match loss |
| Controller phase duration | Controller-local release/completion times; includes orchestration |

Incumbent measurements include the lead between arming observers and joiner entry.
Label them as observation-window delays, not exact remote-enable-to-discovery latency.
Without qualified cross-host clocks we cannot subtract a joiner's enable timestamp
from an incumbent's event timestamp. Even joiner enable-to-match can omit earlier
participant discovery during application creation; record both application-entry and
endpoint-enable origins where relevant. Direct participant-discovery timing requires
an audited event hook, not inference from user endpoint matches.

Preserve pair-level observations and per-endpoint completion distributions separately.
Report timeouts/censored observations and topology deficits alongside latency, so a
fast successful subset cannot hide slow or missing discovery. Retain individual
repetitions, build identities, resource-sampling policy, and control configuration.
The one-joiner case has only one joiner completion value per run; it does not justify
a meaningful p99.9 completion estimate just because it observed many pair matches.

`leave` and `recovery` test graceful endpoint departure and stability, not performance
recovery under data load. Add writes later as an explicitly different scenario.

## Standards mapping and implementation ownership

| Example concept | Standard counterpart / owner |
|---|---|
| QoS library/profile; `base_name`; DDS policy fields | DDS-XML 1.0 §7.3.2 / DDS-JSON 1.0 §7.3.2 |
| Probe type definition | XTypes type representation; consolidated Types building block |
| Domain, registered type, topic | XML/JSON Domains building block (§7.3.4) |
| Participant, publisher/subscriber, writer/reader references | XML/JSON DomainParticipants building block (§7.3.5) |
| Writer/Reader application definitions | XML/JSON Applications building block (§7.3.6) |
| Concrete applications placed on named nodes | Related to XML 1.1 beta Nodes/Deployments; not claimed as beta support |
| Multiplicity, process mapping, domain reservation, capability checks | zzest planning/runtime |
| State order, entry operations, barriers, timing, assertions, reports | zzest experiment semantics |

The stable standards define the reusable DDS concepts, not these TOML spellings.
References: [DDS-XML 1.0](https://www.omg.org/spec/DDS-XML/1.0/PDF),
[DDS-JSON 1.0](https://www.omg.org/spec/DDS-JSON/1.0/PDF), and the
[standards review](zzest-dds-configuration-standards.md).

The example exposes concrete generic tooling requirements: quoted/dotted table
keys, arrays of inline operation records, named collections decoded into typed
records, enum validation, presence-aware overlays, and source-location diagnostics.
Extend existing parser/generator infrastructure for those mechanisms. zidl must
not learn what a role, discovery barrier, or create/delete operation means.
Resource-reference resolution belongs in reusable DDS configuration code; experiment
planning and topology transitions belong in zzest.

This is a worked schema proposal. Next review should assess readability and semantic
boundaries before freezing names, generating IDL, or committing the entire example
to v1. A smaller first implementation can stop after `join`/`expanded` while retaining
the same application and state model.
