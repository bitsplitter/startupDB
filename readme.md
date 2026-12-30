# startupDB

startupDB is a database designed to create REST APIs. It is implemented as an Express middleware function and allows for easy implementation of persistent data endpoints. It features protection from dataloss during hardware failure by persisting individual operations in JSON files and offers high performance by serving all data from memory.

Its CRUD operations map directly to POST, GET, UPDATE/PUT/PATCH and DELETE methods.

## Usage

Example

```
const express = require('express')
const startupDB = require('./dist/server.js')

const app = express()
app.use(express.json())
app.use('/myDB', [startupDB.db({ dataFiles: './resources' })])
app.listen(3000)
```

This will create a database under the `myDB` directory. Every endpoint that starts with `/myDB` will translate to a collection with the same name. So `localhost:3000/myDB/user` will implement POST, GET, PUT, DELETE and PATCH endpoints to create, find, update, delete and change user documents. Data will be persisted to disk in `checkpoint/user` and `oplog/user` directories.

## Methods

StartupDB implements the following methods on all endpoints:

### GET

The `GET` method retrieved data from the database. Retrieving data from a non existing collection will result in a `200 OK` and an empty response, it will not return a `400` error.

### no parameters

`GET localhost:3000/myDB/user` will return all documents in the collection.

### id parameter

`GET localhost:3000/myDB/user?id=peter` will return the document with `id == 'peter'`.

### filter parameter

`GET localhost:3000/myDB/user?filter=lastname=="Smith"` will return all documents with `lastName == 'Smith'`.

The filter parameter supports sandboxed javascript expressions as implemented by [filtrex](https://www.npmjs.com/package/filtrex).

### offset and limit parameters

`GET localhost:3000/myDB/user?offset=10&limit=10` will return documents 11 - 20.

### returnType parameter

returnType parameter can be **object**, **checkPoint** or **array** (default)

`GET localhost:3000/myDB/user?returnType=object` will return all documents as an object using the **id** field as a key.

`GET localhost:3000/myDB/user?returnType=checkpoint` will return all documents as stored in the checkPoint including metadata. The nextOplogId in the metadata can be used for oplog polling.

### POST

The `POST` method adds new documents to the database. POSTing data to a non existing collection will create the collection. The body can contain one object or an array of objects. If the objects have no **id** property, one will be added to each document containing a version 4 UUID string.

If a document is POSTed with an **id** that already exists in the collection, a `409 conflict` error will be returned. To update an existing document, use the `PUT` or `PATCH` methods.

### PUT

The `PUT` method replaces existing documents or created new documents to the database. PUTing data to a non existing collection will create the collection. The body can contain one object or an array of objects. If the objects have no **id** property, one will be added to each document containing a version 4 UUID string. If a document exists in the collection with an **id** mentioned in the body of the `PUT`, the document will be replaced with the new document.

### DELETE

The `DELETE` method removes documents from the database.

### id parameter

`DELETE localhost:3000/myDB/user?id=peter` will delete the document with `id == 'peter'`.

### filter parameter

`DELETE localhost:3000/myDB/user?filter=lastname=="Smith"` will delete all documents with `lastName == 'Smith'`.

The filter parameter supports sandboxed javascript expressions as implemented by [filtrex](https://www.npmjs.com/package/filtrex).

### PATCH

The `PATCH` method updates documents in the database. The body can contain one object or an array of objects. If the objects have no **id** property, one will be added to each document containing a version 4 UUID string.

#### jsonpatch

PATCHes can be performed by [jsonpatch](https://jsonpatch.com/). This allows for lightweight, finegrained updates on large objects. To use **jsonpatch** the objects in the body should follow this schema:

```
{
    "id":string
    "patch":array
}
```

#### Object.assign

If the object has any other schema, the PATCH will be performed by javascript [Object.assign](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Object/assign)

### Writing from a local copy: the fromOpLogId parameter

A client that keeps a copy of a collection (a checkpoint plus the oplog entries it pulled with `GET /collection?fromOpLogId={id}`) computes its writes from that copy. When the copy is older than the collection, such a write can repeat or revert what others wrote: a jsonpatch `add` on an array inserts the same entries again, and a `PUT` puts back old values.

To prevent that, send the id of the last oplog entry the copy holds with the write, on `POST`, `PUT`, `PATCH` and `DELETE`:

`PATCH localhost:3000/myDB/user?fromOpLogId=41`

The write is applied only when nothing was written to the collection since that id. The check is for the whole collection, not per document.

| Situation                                              | Response                                                                                         |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------------------ |
| Nothing was written since                              | `200` with the oplog entries since `fromOpLogId`: the entry of this write                        |
| Others wrote since, and the oplog still holds it       | `409` with `{ error, errorId: "q3ZrT8wLm1Xc", opLog }`. `opLog` holds the entries since the id   |
| A flush removed those entries, or the id never existed | `404` with `{ error, errorId: "Hn5cV2yKp9Ad" }`: load the collection again                       |
| `fromOpLogId` is not a number                          | `400`                                                                                            |

In the last three cases nothing is written. After a `409` the client applies `opLog` to its copy. It can then send the same request again when none of the documents it writes are in those entries, and otherwise has to compute the write again. Other `409` responses (an id that already exists, a write that an array collection does not support) have another `errorId` and no `opLog`.

A write without `fromOpLogId` is applied as it comes. Writes from hooks (`req.startupDB.createObjects` and the like) are never checked.

## API

```
const startupDB = require('startupDB')
```

### startupDB([options])

Returns the database middleware using the given options

### Options

The options object allows you to configure the following options:
| Option Name | Type | Default value | Description |
|-|-|-|-|
| dataFiles | string | './' | Path to data directory |
| validator | function | undefined | Function to validate schema |
| addTimeStamps | function | undefined | Function to add create/modified timestamps. |
| opLogArchive | string | undefined| Path to archive directory |
| serveRawCheckpoint | boolean | false| Stream checkpoint to client, does not keep resource in memory |
| streamObjects | boolean | false| Stream json repsonse to client, does not block the event loop even for large payloads |

#### Schema validation

A schema validator can be passed using the `options.validator` function.

Your function should implement the following interface:

```
/*
 * @param {string} operation: "created" or "modified"
 * @param {object} document: the document to change
 * @return false | array: false or an array with error messages
 */
validator(collection, documents)
```

StartupDB treats validator functions as a last chance to shape the payload before it is copied in-memory and written to the oplog. This means a validator may mutate the documents it receives. That pattern is useful for declarative concerns such as:

-   auto-filling defaults that depend on other fields;
-   applying per-tenant transformations (e.g. locale normalisation);
-   encrypting sensitive values before they leave the HTTP request body.

When you need to modify data (for example, replacing a plaintext secret with its ciphertext), make sure your validator or custom Ajv keyword mutates the original object passed in. StartupDB captures those mutations, so both the persisted checkpoint and the oplog contain the transformed values. JSON Patch payloads are handled too: if the validator changes the materialised document, StartupDB regenerates the patch before appending the entry to the oplog, keeping encrypted data out of the log.

##### JSON Patch helpers

When you rely on JSON Patch requests (`PATCH` with a `patch` array), it is helpful to mark any patch entry that your validator mutates so StartupDB knows the original patch needs to be rebuilt. You can do this by setting a flag—`__validatorMutated = true` is the convention we support—on the patch object while you are inside the validator or custom Ajv keyword:

```
function encryptKeyword(data, ctx) {
    ctx.parentData.value = encrypt(data)        // mutate the value
    ctx.parentData.__validatorMutated = true    // signal that StartupDB should regenerate the patch
    return true
}
```

StartupDB will detect this flag, recompute the patch from the post-validation document, and strip the helper property before persisting or logging. If you do not set the flag, the original patch is kept verbatim.

#### Timestamps

startupDB can auto-timestamp your documents using the `options.addTimeStamps` function.

This function will be called when documents are created or modified. The timestamp function wil be called before your documents will be validated so make sure your schema includes your timestamps when you use te optional schema validation.

Your function should implement the following interface:

```
/*
 * @param {string} operation: "created" or "modified"
 * @param {object} document: the document to change
 * @param {object} oldDocument: the old document (before modify)
 */
function(operation,document,oldDocument)
```

Example

```
function (operation, object, oldObject) {
        if (operation == "created") object.__created = new Date().getTime()
        if (operation == "modified") {
            object.__modified = new Date().getTime()
            if (oldObject) object.__created = oldObject.__created
        }
    }
```

## Commands

startupDB supports several commands that can be executed by sending a POST or GET request to the root.

For example:

```
curl --header "Content-Type: application/json" \
  --request POST \
  --data "{\"command\":\"purgeOplog\",\"collection\":\"00000/sku\"}" \
  http://127.0.0.1:3000/data
```

| Command          | Method | Function                                                                                                                                                                                                                            | Parameters                                                                                  |
| ---------------- | ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
|                  | GET    | List all collections.                                                                                                                                                                                                               |                                                                                             |
| create           | POST   | Create collection, errors when it already exists.                                                                                                                                                                                   | collection:"string", storageType:"array" or "object"                                        |
| drop             | POST   | Removes a collection from memory, oplog and checkpoint directories.                                                                                                                                                                 | collection:"string"                                                                         |
| ensureCollection | POST   | Create collection if it does not exist, no error if it does.                                                                                                                                                                        | collection:"string", storageType:"array" or "object"                                        |
| flush            | POST   | Create checkpoint and flush oplog.                                                                                                                                                                                                  | collection:"string"<br>options:{archive:true/false} mandatory when **opLogArchive** is used |
| inspect          | POST   | return totalNrObjects in memory.                                                                                                                                                                                                    |                                                                                             |
| purgeOplog       | POST   | remove all operations from opLog, restoring collection to previous checkpoint.<br>This is usefull for implementing tests. <br>Collection parameter can be "\*" to purge all collections or a comma separated string of collections. | collection:"string"                                                                         |
|                  |        |                                                                                                                                                                                                                                     |                                                                                             |

## Hooks

startupDB support databasehooks to run endpoint specific code either before or after the CRUD operation. They can be used for everything from authentication to data conversion.

A 'before' hook should implement the following interface:

```
/*
 * @param {object} req: like in Express
 * @param {object} res: like in Express
 * @param {function} next: like in Express
 * @param {string} collection: the name of the collection
 *
 * @return:  {"statusCode":<HTTP StatusCode>,"data":<response body>,"message":<status message>}
 *
 * return {"statusCode":0} when there are no errors
 *
 */
function(req, res, next){
    return {
        "statusCode":200,
        "data":{
            "name":"value"
        },
        "message":"OK"
        }
}
```

An 'after' hook should implement the following interface:

```
/*
 * @param {object} req: like in Express
 * @param {object} response: response object from database
 *
 * @return:  {"error":<HTTP StatusCode>,"data":<response body>,"message":<status message>,"headers":<response headers>}
 *
 * Omit the error property in the response when there are no errors
 */
function(req, response){
    return {
        "data":response.data
        }
}
```

### Hooks and streamed checkpoints or oplogs

Checkpoints and oplogs are streamed to the client as stored on disk. They are never passed through 'after' hooks.

| Request                                      | 'before' hooks | 'after' hooks |
| -------------------------------------------- | -------------- | ------------- |
| `GET /collection?returnType=checkpoint`      | run            | never run     |
| `GET /collection?fromOpLogId={id}`           | run            | never run     |
| `HEAD /collection`                           | never run      | never run     |
| All other GET requests                       | run            | run           |

This means:

-   Use a `beforeGet` hook to decide **whether** a client may read a collection. Returning a status code >= 300 from a `beforeGet` hook blocks checkpoint and oplog requests as well.
-   Do **not** rely on an `afterGet` hook to remove documents or fields a client is not allowed to see. A client can bypass it by requesting `?returnType=checkpoint` or `?fromOpLogId=0`. Oplog entries for deletes contain the complete deleted documents.
-   If clients may only see part of a collection, store that part in a separate collection.

### Calling the database from hooks

Hooks can call the database in-process through `req.startupDB`, without an HTTP round-trip. Each function matches an HTTP method:

| Function                                       | HTTP method |
| ---------------------------------------------- | ----------- |
| `req.startupDB.getObjects(collection, query)`  | GET         |
| `req.startupDB.headObjects(collection)`        | HEAD        |
| `req.startupDB.createObjects(collection, docs)` | POST        |
| `req.startupDB.updateObjects(collection, docs)` | PUT         |
| `req.startupDB.patchObjects(collection, docs)` | PATCH       |
| `req.startupDB.deleteObjects(collection, docs)` | DELETE      |

`headObjects` returns `{ statusCode: 200, headers }` with the same headers as `HEAD /collection`: `x-last-checkpoint-time` (0 when there is no checkpoint) and `x-last-oplog-id` (-1 when the oplog is empty). It reads the checkpoint and oplog files and never loads the collection into memory, so it is a cheap way to check whether a collection exists.

### The oplog entry of a write

Every write is one oplog entry. After a write, hooks can read that entry:

-   an after-hook finds it as `response.operation`;
-   an in-process write (`createObjects`, `updateObjects`, `patchObjects`, `deleteObjects`) returns it as `operation` next to `statusCode` and `data`.

```js
{ operation: 'update', collection: 'user', opLogId: 12, timestamp: { unixTimeStamp, timeStamp }, data: [/* new documents */], oldData: [/* documents before the write */] }
```

`data` holds the new documents (create, update) or the patches (patch); `oldData` holds the documents as they were (update, patch, delete). It is absent when nothing was written, and it is never sent to the client.

`req.startupDB.readOplog(collection)` returns all entries since the collection's checkpoint, in order, as an array. Unlike `?fromOpLogId=` it keeps `oldData` for update and patch entries. It waits for a running write or flush, and it never loads the data of an array collection. After a flush it returns an empty array.

### Route parameters in hooks

To define hooks for a specific route, one would add a middleware function before the catchall route like so:

```
app.use('/data/brands/:brandId/inventory', [beforeGetBrandInventory])
app.use('/data', [db])
```

The `beforeGetBrandInventory` 'hook' can be defined like this:

```
export default startupDB.beforeAll(async (req: LcRequestI, response: Response): Promise<object> => {}
```

In order to access named route parameters, use req.startupDB.params instead of req.params. This is because your hook code will effectively run from within the 'db' module which will have parsed the catchall route instead of the route you defined the hook for. req.startupDB.params gathers params from the rout that the hook was defined for.

### Command in hooks

DBA commands can be executed from with hooks via the dbaCommands function. All sbaCommands are async.
