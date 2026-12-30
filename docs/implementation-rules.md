# Filter implementation rules

These rules bind the implementation. They are for people who change the filter's code. The behavior that users see is in the [filter reference](filter.md), and the structure of the code is in the [architecture](architecture.md).

## Interfaces

- Implement `ProduceRequestFilter` and `FetchResponseFilter`, not the generic request and response interfaces.
- Rewrite records with `RecordStream` from `kroxylicious-kafka-message-tools`, so batches, headers, control records, and producer fields stay intact.
- Resolve storage from the mapping snapshot.

## Not blocking

- Filter methods must not block. Uploads and downloads return `CompletionStage`.
- Two exceptions are accepted. The first: the first use of a region or topic builds its client or credentials provider on the calling thread. Only callers that need the same region or topic wait for it. The second: if the cleanup executor rejects the close of an evicted resource, the calling thread closes it rather than leak it.
- Check what an async client does on the calling thread before it reaches its own timed pipeline. Resolve such values first, and bound that wait where the client's timeout does not reach it.

## Resources

- Create stores and credentials providers on first use and keep them in size-bounded caches.
- Close them on eviction, away from the filter thread unless the cleanup executor rejects the work, and from `FilterFactory.close`.
- Group resources whose lifetimes depend on each other, so none is left using a closed one.
- A cache holds at most its capacity, counting keys still being built. When every slot is being built, refuse a new key retriably.
- Bound anything that can queue behind a slow dependency, and shed rather than accumulate.
- Bound what one fetch response restores before downloading anything. Leave out whole record batches only, and always restore the first one, so the limits alone never stop a consumer.
- Kroxylicious closes the connection when a filter's deferred work takes longer than 20 s. Plan the time a response takes against that limit, not against the client's request timeout.
- Give every store call what is left of one budget below that limit, and carry on only when every call that started has ended.

## Logging

- Log topic, partition, value size, and a short digest prefix.
- Do not log payloads, full object keys, URLs, credentials, or authorization headers.
- Redact a failure before handing it back to a dependency that may log it. The AWS SDK logs whatever escapes its background credential refresh, so an assume-role failure is replaced where it is thrown.
