# zzest and OMG DDS configuration standards

Research note, 2026-10-02. Recommendations below remain proposals.

## Documents checked

The supplied `~/code/OMG_specs` collection contained DDS-XTypes 1.1 and 1.3, DDS
1.4, RTPS 2.2/2.5, and other DDS/IDL standards, but neither consolidated syntax
standard. Downloaded from OMG into that directory:

| File | Standard | Published status checked at OMG |
|---|---|---|
| `formal-18-10-01.pdf` | DDS Consolidated XML Syntax 1.0 | Formal, December 2018 |
| `formal-20-12-01.pdf` | DDS Consolidated JSON Syntax 1.0 | Formal; catalog adoption February 2021, PDF cover March 2021 |
| `ptc-26-02-11.pdf` | DDS Consolidated XML Syntax 1.1 beta | Beta, August 2026 |

Sources: [XML 1.0 catalog](https://www.omg.org/spec/DDS-XML/1.0/About-DDS-XML),
[JSON 1.0 catalog](https://www.omg.org/spec/DDS-JSON/1.0/About-DDS-JSON),
[XML 1.1 beta catalog](https://www.omg.org/spec/DDS-XML/1.1/Beta1/About-DDS-XML).
The XML 1.1 application/deployment XSDs and JSON application schema were also
inspected, not only their prose examples. Temporary extracted text/schema files
are in `/tmp/zzest-omg`; original PDFs are retained in the user's collection.

## What overlaps

DDS-XML 1.0 consolidates older mappings from DDS4CCM (QoS), XTypes (types/data), and
DDS-WEB (applications/domains/entities). Its six building blocks cover QoS, types,
domains, participants, applications, and data samples. Applications group participant
graphs; this is not an executable/process-launch contract. QoS libraries/profiles,
inheritance, topic-name filters, named references, and reusable participant/domain
definitions are particularly relevant to zzest's static graph.
[XML 1.0, §§1, 7.3](https://www.omg.org/spec/DDS-XML/1.0/PDF).

DDS-JSON 1.0 is a formal alternative resource representation, with analogous
building blocks and separate JSON schemas. It is not a draft, a testing protocol,
or simply arbitrary IDL structs serialized to JSON. Its application schema describes
named collections of domain participants, without executable launch/state-machine
fields. [JSON 1.0](https://www.omg.org/spec/DDS-JSON/1.0/PDF),
[application schema](https://www.omg.org/spec/DDS-JSON/20190601/dds-json_applications.schema.json).

XML 1.1 beta adds nodes, TSN configuration, and deployments. A deployment scenario
contains deployments associating named application instances with nodes and
configuration. These additions originate in DDS-TSN. The inspected deployment
schema has node/application references and optional TSN configuration, not process
arguments, supervision, workload actions, or timed experiment transitions.
[XML 1.1 beta, §§7.3.7–7.3.9](https://www.omg.org/spec/DDS-XML/1.1/Beta1/PDF),
[deployment schema](https://www.omg.org/spec/DDS-XML/20260301/dds-xml_deployment_definitions_nonamespace.xsd).

Neither consolidated syntax standard supplies the measured lifecycle we are designing
for zzest. This is a scope finding from the inspected documents, not a claim about
all OMG modeling standards or every vendor's extensions.

## Recommendation for zzest

Retain a TOML experiment language. XML could support comments, so the choice is not
forced by that requirement; the reason to retain TOML is an independently useful
experiment model and existing project infrastructure. Add an architectural boundary
for standard resource import/export rather than claiming TOML is DDS-XML/JSON compliant.

```text
TOML DDS definitions -----+
standard XML/JSON imports +--> reusable DDS resource model
                              + zzest actions/states/placement/measurement policy
                              -> validated execution plan
```

Importing a customer's existing DDS application/QoS configuration is a useful future
workflow: zzest supplies load generators, placement, transitions, and measurements
around it. Standard export describes the representable DDS configuration snapshot;
it cannot promise to export the whole experiment or its temporal behavior.

Make a versioned field/semantics mapping part of schema design now. Implement
adapters as separately scoped deliverables, with QoS a useful first candidate.
Do not add full XML/JSON implementation or XML 1.1 beta deployment support to v1
without a separate scope decision. Use XML 1.0/JSON 1.0 as stable interchange targets;
track the XML beta so our placement vocabulary does not conflict needlessly.

## Design implications

- Separate reusable DDS application definitions from concrete worker processes.
  A zzest process can instantiate a definition; the two concepts need not be identical.
- Keep deployment/placement separate from the experiment state sequence. Qualify
  "deployment scenario" versus "test scenario" in documentation.
- Preserve standard DDS entity/QoS field and enum meanings. Convenience spellings
  can normalize at the authoring boundary. Domain definitions and numeric domain IDs
  are distinct concepts.
- Make omission/presence explicit until inheritance and overrides are resolved.
  A default-filled struct alone cannot distinguish an inherited value from an
  explicit zero/false. This may require generic presence-aware decoding support in
  zidl, rather than copying field masks into every authored file.
- Record resolution provenance. Imported inheritance/topic-filter behavior must
  follow the selected standard; zzest CLI/state overrides are a separate explicit
  layer. Do not apply a generic merge and claim equivalent semantics.
- Keep duration/infinity/unlimited values exact and typed through conversion.
  Do not depend on display strings or floating-point approximations internally.
- Separate syntax validity, reference resolution, DDS semantic validity, and
  candidate capability checks. A valid standard configuration may request features
  the selected worker cannot implement.
- Vendor-specific transport/discovery/security settings require explicit handling.
  Reject unsupported settings in executable plans; any preservation-only import mode
  must identify opaque settings and cannot pretend they were applied.
- Pin standard/schema versions and verify adapters against authoritative schema
  fixtures plus semantic tests. Schema validity alone cannot test inheritance behavior
  or guarantee equivalent behavior across vendors.

## Conformance and ownership

Both 1.0 specifications say they have no independent conformance points and organize
reference/support around complete selected building blocks (§2). Accordingly, advertise
precise supported versions/blocks or a documented subset, not blanket conformance
based on accepting a few examples. This does not require implementing the whole
standard just to model a DDS graph internally.

Generic parsing, presence tracking, and IDL-driven decoding improvements belong in
existing zidl/zzdds infrastructure as appropriate. Reusable DDS-specific configuration
semantics/adapters belong with zzdds or a reusable DDS configuration package, not a
zzest-only decoder and not generic zidl. Type-representation support naturally
associated with IDL can live in zidl; application deployment, test controllers,
workload states, and measurement policy do not belong there.

Next spec-writing task: show one discovery scenario as a DDS application definition
plus a zzest experiment, and map every reusable DDS field to the relevant standard
construct. This will expose any incompatible naming, presence, or inheritance choices
before committing to the TOML schema.
