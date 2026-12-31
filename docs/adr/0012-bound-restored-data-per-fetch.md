# Bound restored data per fetch response

Date: 2026-12-26

## Status

Accepted

## Context

An envelope takes well under 100 bytes in a record, unless its storage ID is long. A fetch response that is small on the
wire can therefore name thousands of large objects. The filter downloads every object a response names and holds the
payloads until it has rewritten the response. A consumer that lags on a topic with large values could make the proxy run
out of memory, or take so long that the proxy or the consumer gave up and the same fetch was repeated.

The broker's fetch limits count envelope bytes, so lowering them in the request does not bound what the filter restores.
A record batch is the smallest part of a response that can be left out safely. A consumer resumes after the last batch it
receives, so it fetches a batch that was left out again.

## Decision

One fetch response restores at most `maxFetchRestoredBytes` (64 MiB by default), counted from the original sizes that the
envelopes declare, and at most `maxFetchRestoredRecords` (500 by default) values.

- The filter takes whole batches, one partition at a time: partitions that are waiting for a turn first, then the others
  in response order. It cuts a partition before the first batch that does not fit, and returns that partition without an
  error. Batches and control batches after the cut are left out too.
- The first batch that holds an envelope is restored whatever its size, so the limits alone never stop a consumer.
- A partition that is cut without any restored batch is served first in the next response on the same connection.
  Without this, the first partition in every response could take the whole allowance for as long as it lags.
- A waiting partition that a response does not include keeps its turn, because an incremental fetch can leave it out for
  a while. A connection remembers at most 1,000 such partitions, so those that a consumer stopped fetching do not
  accumulate. Those absent longest are forgotten first.
- An envelope that cannot be restored, for example a malformed one or one with an unknown storage ID, fails its
  partition only when its batch is within the limits. Otherwise the batches before the cut are returned, and the error
  appears on the fetch that reaches the envelope. The same holds for a topic ID that cannot be resolved.
- A response makes at most one topic name lookup, for the partitions that would download if every partition before them
  succeeded. A failed lookup or an unusable storage ID gives allowance back. If that lets in a partition whose topic name
  was not looked up, it is cut before its first batch that holds an envelope, without an error. Looking its name up in
  the same response would hold back the partitions already admitted, and a response with many failures would need many
  lookups.
- Every envelope of a batch counts towards the limits, including one that cannot be restored. A declared size counts even
  if it is over `maxValueBytes`; a malformed envelope declares none.
- A partition that fails before its downloads uses none of the allowance.

## Consequences

- The restored payloads of one response stay within the byte limit, or the size of one batch if that is larger. The proxy
  holds about twice that while it rewrites the records.
- Earlier versions of the filter fail to start on `maxFetchRestoredBytes` or `maxFetchRestoredRecords`, so a
  configuration that sets them has to drop them before a rollback.
- A lagging consumer needs more fetches. The broker sends the envelopes after a cut again, and the filter scans them
  again.
- Downloads within a response still run one at a time, and the limits do not bound how long they take. Kroxylicious
  0.25.0 gives a filter 20 seconds for one response, then closes the connection, and no setting changes that. A consumer
  whose response takes longer repeats the same fetch and makes no progress while the downloads stay that slow. This
  includes a single batch that takes longer than that on its own. The record limit must be low enough for that many
  downloads to finish well within 20 seconds.
- The limits are per response. Nothing bounds the total across connections.
- The limits bound restored values, not the rest of the memory the filter uses. Before it decides what to restore, it
  holds state for the envelopes in the response, including those beyond a cut, so that state grows with their number.
  Compression lets a small response hold many.
- One batch can still exceed the limits, because a batch is never split and the first is restored whole. A batch with
  more offloaded values than `maxFetchRestoredRecords` does so even when it was produced through the proxy, for example
  501 small values that start with `KRC1` under the default limit. The proxy writes those envelopes itself, so they
  declare the sizes of what the producer sent.
- An envelope that a client wrote can declare far more than that client sent. Produce offloads an envelope-shaped value
  on a topic with an `active` mapping ([ADR 0001](0001-offload-record-values-only.md)), so such an envelope reaches the
  log through a direct write to the broker, through the proxy to a topic with only a `readOnly` mapping, or from before
  produce offloaded it.

## Amendment 2026-12-29

Kroxylicious 0.25.0 gives a filter 20 seconds for one request or response, then closes the connection. The consumer
repeated the same fetch, and the producer the same request, and neither made progress while the store stayed that slow.
This replaces the consequence above that downloads run one at a time.

- The store calls of one produce request or fetch response share 15 seconds. Up to 8 run at a time, and each gets what
  is left as its timeout. An `ObjectStore` ends a call within that time.
- A topic name lookup counts towards the 15 seconds and ends with them, because the proxy's own limit on it is the
  same 20 seconds. Names that did not arrive are treated as unresolved.
- On fetch, each partition is cut before the first batch that was not restored in full, without an error. A partition
  that restored nothing is served first in the next response.
- Running out of time does not hide another failure. A missing object fails its partition with `CORRUPT_MESSAGE`,
  whenever the store reports it and whatever other downloads of that partition report.
- If the response's first batch, the first one the filter takes, is not restored and nothing comes before it in its
  partition, the partition fails with `UNKNOWN_SERVER_ERROR`, because an empty result would hide a batch that never
  fits. The error also reaches a consumer whose next fetch would succeed, for example after a slow topic name lookup.
- On produce, the request fails with `REQUEST_TIMED_OUT`.
- Neither number is configurable. The time only has to stay below a limit that is not configurable either, and an
  earlier version of the filter would fail to start on a new setting.

A batch that cannot be restored within the time stays at its offset, and a request whose uploads cannot fit fails on
every retry. Keeping downloaded values between retries, or splitting a batch, would change that and is not done here.

## Amendment 2026-12-31

The S3 store still limited each attempt to 10 seconds, so a single upload or download could not use the 15 seconds. It
now limits each attempt, like the whole call, to what is left of the timeout.

An attempt on a stalled connection is therefore no longer abandoned after 10 seconds and retried within the same
request or response. The producer's retry or the consumer's next fetch covers it. Keeping the 10 seconds, and
documenting them as the longest a single upload or download can take, was rejected.

## Amendment 2026-12-31: state held before the downloads end

The filter kept a reference for every envelope of a response until it forwarded the response, including the envelopes
beyond a cut. This replaces the consequence above about that state.

- The first pass keeps only the envelope count and declared size of each batch. Envelopes of admitted batches are decoded
  again for their references, and a partition that fails to resolve them keeps none.
- A partition is read no further than the first batch with a defect, or the first batch that would not fit even if the
  partition had the whole allowance. No later batch can be admitted, whatever the other partitions take.
- Admission order and what a consumer receives are unchanged.

Heap held for one partition while its downloads were pending, with the default limits, measured as the heap used after a
full collection minus the heap used before the filter received the response:

| Envelopes in the response | Response size | Before  | After  |
|---------------------------|---------------|---------|--------|
| 19,000, 1 per batch       | 2.4 MB        | 6.9 MB  | 0.4 MB |
| 330,000, 1 per batch      | 42 MB         | 117 MB  | 0.3 MB |
| 330,000, 100 per batch    | 22 MB         | 55 MB   | 0.2 MB |
| 1,000,000, 1000 per batch, gzip | 2.5 MB  | 166 MB  | 0.4 MB |

What still grows:

- Each partition keeps up to `maxFetchRestoredRecords` + 1 batch counts of about 40 bytes, so about 20 KB at the default.
  The partitions before it can leave it no allowance, but that is only known after topic names and storage IDs are
  resolved, because a partition that fails gives its allowance back. Cutting the whole response while it is read would
  change which partitions are admitted and was not done.
- A first batch that is over the limits is restored whole, so it keeps a reference for each of its envelopes.
- Every record is still decompressed and iterated, and the envelopes of admitted batches are decoded twice.
