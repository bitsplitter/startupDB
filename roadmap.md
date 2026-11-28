# StartupDB 1.0.43: Streaming response

### Why

Serving a large payload involves JSON.stringify which blocks the event loop.

# StartupDB 2.5: NDJSON oplog

-   Changes metadata record:

    -   remove nexOpLogId
    -   change dbEngine to "2.5"

            {
            options: {storageType: string <array | object>},
            lastAccessed: unix timestamp <last accessed in memory>,
            lastModified: unix timestamp <last modified in memory>,
            data: object | array <will hold data in memory>,
            checkPointTime: unix timestamp <last time checkPoint was saved>,
            checkPointSize: number <size in bytes>,
            savedAt: string <HR checkpointTime>,
            dbEngine: "2.5"
            }

-   HEAD should:
    -   **Content-type (json | ndjson)**
    -   For **ndjson** :
        -   'x-last-checkpoint-time': checkpoint file creation timestamp
        -   'x-last-oplog-id': oplog file size **_( 'x-last-oplog-id': fsStats.size || -1)_**
-   oplog folder:

    -   opLog is stored in 1 file: latest.json.
    -   There is no need for a header.
    -   opLogId now becomes a byte offset in the oplog file

-   Operations:

    -   DELETE and PATCH operation no longer store the old data.
    -   Append operation to single oplog file, do not write every operation to it's own file

-   processOplog:
    -   parse individual json line
    -   if it is an object without a $operation property: do same as checkpoint
    -   if it is an object with $operation and $payload properties =>
        -   $operation == ‘delete’ delete $payload.id from cache
        -   $operation == ‘patchAssign’ Object.assign $payload to $payload.id in cache
        -   $operation == ‘patchDiff’ jsonPatch.applyPatch $payload to $payload.id in cache
-   sendOplog should stream the checkpoint starting at file location ‘opLogId’ (which is now an offset in the oplog file)
-   Client.js NDJSON:
    -   processOplog like server does. Only difference is that opLogId is not an operation counter but a byte counter.

# StartupDB 2.6

### Re-introduce gziped checkpoints

### Stream operations

-   Operations:

    -   POST should not check for existing docs, i.e. PUT == POST
    -   This way, we can stream operations by appending them to the oplog, no need to have the entire collection in memory. If the collection happens to be in memory, the server applies the operation on the in-memory cache after appending it to the oplog. If not, it only streams the operation to the oplog.
