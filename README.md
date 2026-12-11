# Fenced handoff for a durable event outlet

An instrument source assigns sequences to text events in SQLite WAL. Separate relay processes stage up to 16 events after the sink's durable checkpoint. The sink admits contiguous events from its current relay and epoch, verifies exact replays and rejects gaps or stale deliveries. Switching relays and committing receipts serialize in the same sink database. The new relay resumes from the last committed sequence even if the first relay has a staged copy. A replay counts as the same event at the sink, while source appends always create a new sequence.

A standby relay can also pre-fetch a bounded suffix so a cutover survives losing the source. `POST /reserve` with `expected` (current sink generation), `after` (exclusive start) and `through` (inclusive end) copies 1–64 contiguous events onto the sink, outside the delivery cursor. A later `POST /switch` with `reserved: true` is only accepted when that relay holds the reservation for `expected` and the sink has already confirmed `after`; it advances the generation without acknowledging anything early. The new primary keeps staging from the reservation with the usual 16-event batches up to `through`, even with the source unreachable, across restarts of both processes, then falls back to the source. A failed or plain switch keeps the old behavior, and the next successful switch ends the guarantee.

Python 3.11 with standard-library SQLite. Trusted service endpoints run on a local internal network, relay identity is configuration, and the demo explicitly drives delivery. The Compose demonstration uses temporary databases and a cached verifier image or a compatible cached image named by `RELAY_IMAGE`.

The synthetic demo hands off after sequence 16 while four producers append, rejects the old relay's staged batch, and verifies that all 52 events arrive in order with no duplicate rows. Five separate Compose containers cover the source, sink, two relays and the client. The unit suite additionally runs the reserved rescue: relay `a` reaches 16, `b` reserves 33–50, a cutover is refused until `a` fills 17–32, and a restarted `b` delivers through 50 with the source cut before resuming at the source.

```sh
python3 -B -m unittest -v
python3 -B demo.py
sh check.sh
```
