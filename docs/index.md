# Documentation index

## Start

Evaluate AGCoord and understand the model before changing a host or repository.

- [Overview](overview.md) — what AGCoord is for, the two-minute try-out, and commands.
- [Why AGCoord exists](why.md) — coordinating coding agents on a shared machine and
  making the gate and merge one operation.
- [Concepts](concepts.md) — brokers, jobs, lanes, claims, bindings, receipts, and maintenance.
- [Where AGCoord sits](comparison.md) — compare AGCoord with hosted merge queues, job
  queues, session managers, sandboxes, and local CI runners.

## Guides

Follow these in adoption order, from a first local job to shared overflow capacity.

1. [Quickstart](quickstart.md) — install without root, run a job, and watch jobs queue.
2. [Install and enforce on a host](installation.md) — install, upgrade, and remove user-mode
   or managed-host deployments; the [native host reference](native_host.md) defines enforcement.
3. Wire up a repository and coding agents:
   [repository configuration](repository.md) walks through `agcoord.toml` gates, claims,
   scratch, and child CPU leases; [coding agents](agents.md) covers persistent instructions
   and handbacks; [native skill installation](skills.md) connects supported agent hosts.
4. [Prepare a repository for overflow](overflow.md) — declare the toolchain, make checks
   portable, and choose runtime capabilities once for either backend.
5. [Set up an SSH overflow pool](overflow_ssh.md) — prepare a remote host and SSH identity,
   register a pool, verify placement and cleanup, and recover from common failures.
6. [Set up a Google Cloud overflow pool](overflow_gcp.md) — provision Terraform and IAM,
   configure Batch or Cloud Run, share a result cache, and maintain pool configuration.
7. [Troubleshoot and recover](troubleshooting.md) — refusals, handbacks, host probe failures,
   and enforcement events with the next action.

## Reference

Canonical contracts, schemas, and architecture. Guides link here for exact rules.

- [Coordinator contract and operations](coordinator.md) — scheduling, resource and pool
  schemas, repository lanes, atomic landing, cleanup, CLI, and TUI contracts.
- [Adaptive land batching](adaptive_land_batching.md) — group-testing objective, golden-ratio
  doubling curve, recency-weighted Laplace failure-rate estimator, worked scenarios, and model
  limits.
- [Screening batch additions](batch_screening.md) — how a repository's fast check keeps bad
  combinations out of a batch, when it pays, whom it trusts, worked scenarios, and limits.
- [Allocation history](allocation_history.md) — durable broker recording, capacity normalization, time bins, and graph limits.
- [Cloud log subscriptions](cloud_log_subscriptions.md) — leases, read rates, and output delay.
- [Constrained-placement CSP](placement_csp.md) — unified quota-bucket and execution-shape
  formulation, Filter/Score selection, discrete vs. continuous packing, worked scenarios, and
  model limits.
- [Maintenance command reference](reference.md) — drain, cancel, image, and upgrade options.
- [Native broker architecture](native_broker.md) — executable scope, trust model, durable
  protocol, worker boundary, and compatibility.
- [Native host deployment](native_host.md) — supported host, package verification, managed
  service, AppArmor boundary, enforcement proof, and guarded maintenance.
- [Conformance](conformance.md) — versioned behavior and the executable release gate.
- [Migrating a pre-native spool](native_migration.md) — compatibility and migration contract.

## Project

- [Changelog](changelog.md) — published user-facing changes by version.
- [Contributor guardrails](guardrails.md) — repository-wide rules in `AGENTS.md`.
- [Contributor workflow](contributing.md) — tracking, isolation, validation, landing, and cleanup.
- [Packaging and release](releasing.md) — distribution identity, validation, and publication.
- [Session handoff format](session_handoff_format.md) — report changed work and open decisions.
- [Asset sources](assets/README.md) — mascot provenance, the terminal UI screenshots, and the command that regenerates them.

```{toctree}
:hidden:
:caption: Start

overview
why
concepts
comparison
```

```{toctree}
:hidden:
:caption: Guides

quickstart
installation
repository
agents
skills
overflow
overflow_ssh
overflow_gcp
troubleshooting
```

```{toctree}
:hidden:
:caption: Reference

coordinator
adaptive_land_batching
batch_screening
cloud_log_subscriptions
allocation_history
placement_csp
reference
native_broker
native_host
conformance
native_migration
```

```{toctree}
:hidden:
:caption: Project

changelog
guardrails
contributing
releasing
session_handoff_format
assets/README
```
