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
