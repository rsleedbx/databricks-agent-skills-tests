# Results from the tests

What the runs showed, without the figures. Each point links to its source. The measured figures themselves, with the configuration of each run, are kept in the internal notes. Back to the [README](../README.md).

- **A database branch in a fraction of a second.** `juicefs clone` branches a master in well under a second (measured results: internal notes).
  - **Reads:** a full read of a large Postgres table was faster from object storage than from the small local disk on this setup, and local disk speed depends on its I/O mode (measured results: internal notes).
  - **Writes:** JuiceFS writes are slower than local XFS, so XFS reflink clones are the choice for high change rates ([benchmark](../skills/lfc-source-cloud-vm/references/juicefs-branches.md)).
- **110 million rows without moving a byte over the network.** All six TPC workloads at scale factor 1 (B, C, H, DS, E, DI) were generated inside SQL Server 2022 with `INSERT … SELECT`, every table at its target size ([2026-10-17-tpc-sf1-masters](../results/2026-10-17-tpc-sf1-masters.md)). The generation time is in the internal notes.
- **Change events are much smaller.** Debezium events into Zerobus shrink with the event-size settings, with nothing silver needs lost ([what each setting saved](../skills/zerobus-debezium-test/references/debezium.md#event-size-what-each-setting-saved)).
- **Schema-change claims run unattended.** The full SQL Server ADD COLUMN test takes long on standard CDC, and longer on integrated CDC (measured results: internal notes). Integrated updates are stopped as soon as nothing is left to apply, instead of waiting out the idle run.
