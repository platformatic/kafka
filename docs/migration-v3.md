# Migrating to version 3

## Internal client members

Version 3 removes the symbol-based client methods and properties used for inheritance and communication
between library components. There are no compatibility aliases.

The following exports have been removed from `@platformatic/kafka`:

- `kCheckNotClosed`
- `kContext`
- `kGetApi`
- `kGetBootstrapConnection`
- `kGetConnection`
- `kListApis`
- `kMetadata`
- `kOptions`
- `kPerformDeduplicated`
- `kPerformWithRetry`
- `kValidateOptions`

Code that imports these symbols, calls symbol-based methods, changes symbol-based properties, or overrides
these methods must be updated. Reflecting on instances or prototypes to find the former symbols is also
unsupported.

The library now uses `_`-prefixed members for internal inheritance and collaboration, and JavaScript `#private`
members for implementation details that do not need external access. `_`-prefixed methods and properties are
strictly internal: applications must not call, read, modify, or override them. They are not supported extension
points and may change or disappear in minor or patch releases. Do not migrate application code to these members.

Use documented APIs instead:

- `client.listApis()` lists broker-supported API versions.
- `client.metadata()` retrieves cluster metadata.
- `client.connectToBrokers()` connects to brokers.
- `client.context`, `client.clientId`, `client.instanceId`, and `client.type` expose client information.
- Constructor options configure validation, retries, connections, and other client behavior.
- Documented events and diagnostic channels provide observability.

There is no public replacement for overriding internal request dispatch, retry logic, or communication between
consumers, streams, producers, and transactions. Integrations that depended on these mechanisms must use
documented APIs or require a separately designed public extension point.

The documented producer, consumer, share-consumer, admin, stream, and transaction APIs retain their behavior.
Symbols used for callbacks and internal data markers are not part of this removal.
