# TokTaken CLI

## Inspect and recover dead letters

Run `toktaken doctor` to check upstream health, the relay, harness installations, and the local queue. The command and the Hub’s doctor view are read-only. They show the failed targets, recorded errors, and reasons a file can or cannot be recovered. A file can have several diagnostic categories.

```sh
toktaken doctor
toktaken doctor --repair --upstream secondary
toktaken doctor --repair
toktaken flush
```

Choose the filtered repair for one upstream or omit the filter to recover all eligible failures. Repair works offline. It normalizes legacy payloads, merges failed targets into the spool, and preserves confirmed sibling deliveries. The spool write completes before removal of the matching archive. If interrupted, rerun the same repair command.

Legacy timings above the signed 32-bit limit become unknown during recovery. Clean IDs keep their values. IDs containing NUL bytes use the same deterministic hashes as live reporting.

Corrupt records, invalid identities or usage, and records with ambiguous, removed, or disabled targets stay archived. Check the explanation for each file and restore the original upstream configuration if needed. A legacy record without destination information requires a single configured upstream.

Repair starts no uploads or relay. Run `toktaken flush` when ready to send the backlog, or `toktaken flush --upstream secondary` to deliver only to that upstream. Normal hook and relay activity can also flush pending entries.
