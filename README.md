# Fenced handoff for a durable event outlet

An instrument source assigns sequences to text events in SQLite WAL. Separate relay processes stage up to 16 events after the sink's durable checkpoint. The sink admits contiguous events from its current relay and epoch, verifies exact replays and rejects gaps or stale deliveries. Switching relays and committing receipts serialize in the same sink database. The new relay resumes from the last committed sequence even if the first relay has a staged copy. A replay counts as the same event at the sink, while source appends always create a new sequence.

Python 3.11 with standard-library SQLite. Trusted service endpoints run on a local internal network, relay identity is configuration, and the demo explicitly drives delivery. The Compose demonstration uses temporary databases and a cached verifier image or a compatible cached image named by `RELAY_IMAGE`.

The synthetic demo hands off after sequence 16 while four producers append, rejects the old relay's staged batch, and verifies that all 52 events arrive in order with no duplicate rows. Five separate Compose containers cover the source, sink, two relays and the client.

```sh
python3 -B -m unittest -v
python3 -B demo.py
sh check.sh
```
