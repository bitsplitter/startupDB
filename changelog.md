# v2.3.2

-   Fixed: `req.startupDB.pullOplog` missed the last changes when another process flushed them before they were pulled. After a flush the oplog folder is empty, which looked like "nothing new", so the copy stayed old until the next write. `pullOplog` now also compares the birthtime of `latest.json` with that of the checkpoint the copy was loaded from, and loads the collection again when it differs.

# v2.3.1

-   Fixed: `ensureCollection` did nothing when the collection had been read before it existed. The read leaves an empty object collection in memory, and `ensureCollection` took that for the collection. With `storageType: 'array'` the collection then stayed an object collection: its rows got ids, and it had no checkpoint and no manifest. `ensureCollection` now creates the collection as long as nothing was written to it, and waits for a load that is on its way.

# v2.3.0

-   A write (`POST`, `PUT`, `PATCH`, `DELETE`) with `?fromOpLogId=` is applied only when nothing was written to the collection since that id. Otherwise nothing is written: the response is `409` with the missed oplog entries in `opLog`, or `404` when a flush removed them. See "Writing from a local copy" in the readme.
-   **Breaking for clients that send `fromOpLogId` with a write**: before, the write was always applied and the parameter only selected the oplog entries in the response. A client with an old copy could repeat array entries (jsonpatch `add`), revert newer values, or bring back a deleted document.
-   Fixed: a write with a `fromOpLogId` that a flush had removed was applied and then answered with `404`. It is now refused before anything is written. The same goes for a `fromOpLogId` that is not a number (`400`).

# v2.2.0

-   After a write, hooks get the oplog entry it made as `response.operation` (`opLogId`, `timestamp`, `data`, and `oldData` for update, patch and delete). The in-process writes (`req.startupDB.createObjects`, `updateObjects`, `patchObjects`, `deleteObjects`) return it the same way. It is never sent to the client.
-   Added `req.startupDB.readOplog(collection)`: the complete oplog entries since the checkpoint, in order. Unlike `?fromOpLogId=` it keeps `oldData` for update and patch entries. It never loads the data of an array collection.

# v2.1.1

-   Fixed: a **flush** of an array collection that raced another flush or a write could write a `latest.json` without `data` and clear the oplog. Every later load of that collection then failed with `Cannot read properties of undefined (reading 'push')`. The flush now checks under the lock that the data is still loaded and reloads it when needed.
-   Loading a checkpoint without `data` now fails with a 503 that names the file, instead of a TypeError while replaying the oplog.

# v2.1.0

-   Added `req.startupDB.headObjects(collection)`: the in-process counterpart of `HEAD /collection`. It returns the same headers and never loads the collection.
-   Removed NDJSON checkpoints: the `contentType` option of the **flush** command, loading `latest.ndjson`, and serving checkpoints as `application/x-ndjson`. Checkpoints are always `latest.json`.
-   Removed gzip support: `latest.json.gz` / `latest.ndjson.gz` checkpoints are no longer served.
-   `HEAD /collection` always reports `Content-Type: application/json`.

# v1.0.41

-   Added option to streaam json arrays to client preventing unblocking the eventloop for large payloads

# v1.0.40

-   Added option to streaam json objects to client preventing unblocking the eventloop for large payloads

# v1.0.39

-   GET method now supports **limit** and **offset** parameters. Only in combination with the (default) **returnType=array**

# v1.0.38

-   Checkpoints are now streamed to the client
