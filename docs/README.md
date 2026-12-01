# cadeloop docs

Usage, settings and current benchmarks are in the [top-level README](../README.md).
This folder holds what sits behind it.

| document | what it is |
|---|---|
| [learn/](learn/README.md) | An illustrated tour: event loops from the basics, Windows and Linux I/O, cadeloop's layers, the HTTP server, comparisons, measuring. |
| [architecture.md](architecture.md) | How the crates and the Python package fit together. |
| [decisions.md](decisions.md) | Architecture decision records (ADRs): what was chosen, what was measured, what was rejected. |
| [compatibility.md](compatibility.md) | The asyncio surface supported, per Python version, and known gaps. |
| [benchmarks.md](benchmarks.md) | Benchmark method; [Linux](benchmarks-linux.md) and [Windows](benchmarks-windows.md) results in full. |
| [ops.md](ops.md) | Operations: logging, introspection, latency-mode measurements, cutting a release, release wheels. |
| [roadmap.md](roadmap.md) | Milestones: what is done and what remains. |
| [risks.md](risks.md) | The risk register and each risk's mitigation. |
| [requirements-traceability.md](requirements-traceability.md) | Each requirement (R-xxx) mapped to code and tests. |
| [cross-audit-v1.1.5.md](cross-audit-v1.1.5.md) | The external audit of v1.1.5: each finding's verdict. |

The history of individual fixes is the git log.
