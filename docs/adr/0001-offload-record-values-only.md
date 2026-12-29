# Offload record values only

Date: 2026-11-03

## Status

Accepted

## Context

Kafka record keys, headers, and timestamps are used for partitioning, compaction, joins, and ordering. A tombstone is a
null value. Moving any of those fields to S3 would change consumer behavior.

## Decision

Offload a record value only when its size is greater than `thresholdBytes`. Leave the key, headers, timestamp, null
values, tombstones, and empty values in the Kafka record. Preserve the batch compression type and the idempotent or
transactional producer id, epoch, and base sequence.

## Consequences

Consumers that use the proxy see the original record metadata. The broker stores an envelope in place of a large value.
Values at or below the threshold, including empty values, are unchanged.

## Amendment 2026-11-04

Control batches and transaction markers are not offloaded. A rewrite must keep each record in its original batch and
copy headers, timestamps, compression type, and producer id, epoch, and base sequence. Flattening every record into one
new batch is not acceptable: it drops headers and transactional fields and can break idempotent producers.

## Amendment 2026-12-29

On a topic with an `active` mapping, a value that starts with the envelope magic `KRC1` is offloaded whatever its size.
Left in the record, it would be read as an envelope on fetch: a malformed one failed that offset, and a well-formed one
was replaced by the object it named. Rejecting the produce was the alternative, but the value is valid Kafka data.

A tool that copies envelopes from the broker back through the proxy now stores each envelope as a value, so its consumers
receive the envelope bytes. Topics without an `active` mapping and direct writes to the broker are not covered.
