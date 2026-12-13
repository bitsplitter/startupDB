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
