import v8 from 'v8'
import {
    Req,
    Res,
    DBResponse,
    DBDataObject,
    DBOptions,
    DBConfig,
    Operation,
    CollectionOfObjects,
    Database,
    ArrayOfDBDataObjects,
    CrudFunctions,
    OperationType,
    DBbeforeHookFunction,
    DBafterHookFunction,
    Collection,
    CollectionMeta,
} from './types'
import { NextFunction } from 'express'
import path from 'path'
import { pipeline } from 'stream'
import { compileExpression } from 'filtrex'
import { v4 as uuidv4 } from 'uuid'
import jsonPatch from 'fast-json-patch'
import { Mutex, MutexInterface } from 'async-mutex'
import util from 'util'
const debugLogger = util.debuglog('startupdb')
import persist from './persistence'
import dbaCommands from './dbaCommands'
import tools from './tools'
import fs from 'fs-extra'
import streams from './streams'

/**
* startupDB is a "no DB". A filebased database.
* It is meant to fast and cost effective for databases that 'fit in memory'.
* It implements CRUD operations over a REST API
*
* StartupDB is organized into collections.
* Collection names can be namespaced arbitrariliy
* Access to different endpoints can be implemented with existing Express Auth middleware
*
* GET /collection
* returns 200: the entire collection
* 
* GET /collection?id={id}
* returns 200: the document from collection with id = {id}
*
* GET /collection?filter={condition}
* returns 200: the documents from collection that satisfy the {condition}
* see https://www.npmjs.com/package/filtrex for more information on filters
* custom functions available in filters:
*   - lower(s) => return s.toLowerCase() 
*   - upper(s) => return s.toUpperCase() 

*
* POST /collection
* creates a document in "collection"
* if an "id" property does not exist, a uuid is added as id
* returns 200: the id of the document
* returns 409: if the document with the given id already exists
*
* PUT /collection
* updates a document in "collection"
* returns 200: the id of the document
* returns 404: if the document with the given does not exist
*
* Data is stored in files
* <dataFiles>/checkpoint/latest.json -- last flushed collection (zipped)
* <dataFiles>/oplog/*.json -- one file per CRUD operation
*
*
* Usage:
* app.use(startupDB(options))
*
* Options:
* - dataFiles: path to store the DB files. default .<route>
* - readOnly
* 
*
* Examples:
* app.use(startupDB({ "route": "/brands", "dataFiles": "/Users/jeroen/brands", "readOnly": true }))
* app.use(startupDB({ "route": "/data" }))
*
*/

const startupDB: Database = {} // This is where we keep the database in memory
// It's hard to calculate the memory footprint of JSON objects in memory, the best we can do is estimations
// and recalculate when we veer off course too much
let usedBytesInMemory = 0 // Keeps track of the total memory ised by the database.

/**
 * DB_CACHE_OVERHEAD_RATIO:
 * Ratio of stringified vs. in-memory objects
 *
 * Everything >= 2 sounds OK.
 * i.e.:
 * {"a":"a"}: Size on disk=9. Allocated>18. Size in memory is 4. 2 bytes for key and 2 byts for value (UTF-8)
 * {"a":0}:   Size on disk=7. Allocated>14. Size in memory is 10. 2 bytes for key, 8 for float.
 * {"key":"value","key1":0,:"key2":3.14}:
 *            Size on disk=37. Allocated>74. Size in memory is 48. 22 for keys, 10 for string value, 2*8 for floats
 **/
const DB_CACHE_OVERHEAD_RATIO = 2 // TODO: Make configurable
const DB_CACHE_FRACTION = 80 / 100 // Fraction of memory to use for Database cache, leave the rest for API and NodeJS. TODO: Make configurable
const MAX_BYTES_IN_MEMORY = parseInt('' + (v8.getHeapStatistics().heap_size_limit * DB_CACHE_FRACTION) / DB_CACHE_OVERHEAD_RATIO)
const GC_SWEEP_PERCENTAGE = 20 // Percentage of memory to sweep to prevent the GC to kick in too frequently

const propFunction = function (propertyName: string, get: (arg0: string) => any, obj: any) {
    const positionOfDot = propertyName.indexOf('.')
    if (positionOfDot < 0 && propertyName in obj) return get(propertyName)
    return propertyName.split('.').reduce((o, k) => (o || {})[k], obj)
}
let myFilter = (s: string) => false
const lower = (s: string) => s.toLowerCase()
const upper = (s: string) => s.toUpperCase()
const len = (s: string) => s.length

const extract = function (array: Array<any>, property: string) {
    if (!Array.isArray(array)) return undefined
    return array.map((v) => v[property])
}
const filtrexOptions = { extraFunctions: { lower, upper, extract, len }, customProp: propFunction }

function logDateFormat(date: Date) {
    return date.toString().substring(0, 33)
}

function anyObjectIdExistsInCollection(payload: Array<DBDataObject>, collectionCache: CollectionOfObjects): boolean {
    return !!payload.find((item) => item.id && collectionCache[item.id])
}
function getObjectsForIdsInPayload(payload: Array<DBDataObject>, collectionCache: CollectionOfObjects): ArrayOfDBDataObjects {
    return payload.filter((item) => collectionCache[item.id]).map((item) => collectionCache[item.id])
}
function addIdsToItemsThatHaveNone(payload: Array<DBDataObject>): void {
    for (const item of payload) if (!item.id) item.id = uuidv4()
}
function validateDocuments(validator: Function, collection: string, documents: CollectionOfObjects) {
    try {
        const errors = validator(collection, documents)
        if (errors) return { statusCode: 400, message: { error: errors, errorId: '8XMXXtvHbEVP' } }
    } catch (e) {
        return { statusCode: 500, message: { error: 'Error during validation', errorId: 'WGVaQoFs1xy2' } }
    }
    return { statusCode: 0 }
}
const crud = <CrudFunctions>{}
crud.create = function (operation: Operation, collectionId: string, db: DBConfig, length: number): DBResponse {
    if (startupDB[collectionId]?.options?.storageType == 'array') {
        for (const item of operation.data) {
            const arr = <ArrayOfDBDataObjects>startupDB[collectionId].data
            arr.push(item)
        }
        const delta = length || JSON.stringify(operation.data).length
        startupDB[collectionId].length += delta

        usedBytesInMemory += delta
    } else {
        for (const item of operation.data) {
            if (!startupDB[collectionId].data[item.id]) {
                // If length is not given, calculate dynamically
                const delta = length == 0 ? JSON.stringify(item).length : 0
                startupDB[collectionId].length += delta
                usedBytesInMemory += delta
            }

            startupDB[collectionId].data[item.id] = item
        }
        if (length != 0) {
            // If length is given, it describes the whole payload so ony add it once
            const delta = length
            startupDB[collectionId].length += delta
            usedBytesInMemory += delta
        }
    }
    return { statusCode: 200 }
}
crud.delete = function (operation: Operation, collectionId: string, db: DBConfig, length: number): DBResponse {
    for (const item of operation?.oldData || []) delete startupDB[collectionId].data[item.id]
    return { statusCode: 200 }
    // We do not update memory consumption, deletes are rare and not worth the uncertainty of inacurate lengths
}
crud.update = function (operation: Operation, collectionId: string, db: DBConfig, length: number): DBResponse {
    crud.create(operation, collectionId, db, length)
    return { statusCode: 200 }
}
crud.patch = function (operation: Operation, collectionId: string, db: DBConfig, length: number): DBResponse {
    const addTimeStamps = db.options.addTimeStamps
    for (const item of operation.data) {
        const originalDocument = startupDB[collectionId].data[item.id] || {}
        const document = <DBDataObject>tools.deepCopy(startupDB[collectionId].data[item.id] || {})
        let patchedDocument = document
        try {
            if (typeof addTimeStamps == 'function') addTimeStamps('modified_patch', patchedDocument, document, item)
            if (item.patch) {
                patchedDocument = jsonPatch.applyPatch(document, item.patch).newDocument
            } else patchedDocument = Object.assign(patchedDocument, item)
        } catch (err) {
            return { statusCode: 400, message: { error: 'Invalid patch', errorId: 'SYtSsvvMlKiE' } }
        }
        if (typeof db.options.validator == 'function') {
            const errors = validateDocuments(db.options.validator, operation.collection, patchedDocument)
            if (errors.statusCode > 0) return errors
            if (item.patch && patchedDocument.__validatorMutated) {
                const refreshedPatch = jsonPatch.compare(originalDocument, patchedDocument)
                item.patch = refreshedPatch
                delete patchedDocument.__validatorMutated
            }
        }
        startupDB[collectionId].data[item.id] = patchedDocument
        // If length is not given, calculate dynamically
        const delta = length == 0 ? JSON.stringify(item).length : 0
        startupDB[collectionId].length += delta
        usedBytesInMemory += delta
    }
    if (length != 0) {
        // If length is given, it describes the whole payload so ony add it once
        const delta = length
        startupDB[collectionId].length += delta
        usedBytesInMemory += delta
    }
    return { statusCode: 200 }
}
const applyCRUDoperation = function (operation: Operation, db: DBConfig, length: number): DBResponse {
    const crudOperation = operation.operation
    const collection = operation.collection
    const collectionId = db.dataFiles + '/' + collection
    const crudFunction = crud[crudOperation]

    const response = crudFunction(operation, collectionId, db, length)
    startupDB[collectionId].lastModified = new Date().getTime()
    startupDB[collectionId].lastAccessed = startupDB[collectionId].lastModified
    return response
}
function getOplogIDsFromFileNames(files: Array<string>, checkPoint: number): Array<number> {
    const opLogIds: Array<number> = []
    for (const fileName of files) {
        if (!persist.isOplogFileName(fileName)) continue
        const opLogId = parseInt(fileName)
        if (opLogId <= checkPoint) continue // Not relevant because they are already flushed
        opLogIds.push(opLogId)
    }
    return opLogIds
}

// Collections with a corrupt oplog. Every request on them fails fast with the same error until an operator
// repairs the files and runs clearCache (or drops / purges the collection).
const faultyCollections: { [collectionId: string]: any } = {}

const OPLOG_CORRUPT = 'OPLOG_CORRUPT'
const OPLOG_LEADING_GAP = 'OPLOG_LEADING_GAP'
const OPLOG_READ_ERROR = 'OPLOG_READ_ERROR'

const oplogError = function (collection: string, opLogId: number, detail: string, errorId: string, statusCode: number) {
    const message = `Oplog fault in collection '${collection}' at opLogId ${opLogId}: ${detail}`
    return Object.assign(new Error(message), { statusCode, code: errorId, body: { error: message, collection, opLogId, errorId } })
}

const latchOplogFault = function (db: DBConfig, collection: string, opLogId: number, detail: string) {
    const collectionId = db.dataFiles + '/' + collection
    const err = Object.assign(oplogError(collection, opLogId, detail, OPLOG_CORRUPT, 500), { latched: true })
    console.error(`STARTUPDB OPLOG FAULT: ${err.message}`)
    faultyCollections[collectionId] = err
    if (startupDB[collectionId]) {
        usedBytesInMemory -= startupDB[collectionId].length || 0
        delete startupDB[collectionId]
    }
    return err
}

const throwIfFaulty = function (db: DBConfig, collection: string) {
    const fault = faultyCollections[db.dataFiles + '/' + collection]
    if (fault) throw fault
}

/**
 * What to do when the first oplog file after checkPoint is not checkPoint + 1:
 * - 'latch': the checkpoint is known to be current, so the file is missing: latch the collection as faulty.
 * - 'throw': the checkpoint may be stale (another process flushed in the meantime): throw a transient 503.
 * - 'ignore': the caller handles it.
 */
type LeadingGapPolicy = 'latch' | 'throw' | 'ignore'

//
// Loop over all opLog files after a certain checkPoint and call a function on their content, in order.
// The files must be contiguous and contain valid JSON: anything else latches the collection as faulty.
//
const processOplog = async function (
    collection: string,
    db: DBConfig,
    checkPoint: number,
    func: (operation: Operation, length: number) => void,
    leadingGap: LeadingGapPolicy = 'throw'
) {
    const dataDirectory = './oplog/' + collection
    const files = await persist.readdir(dataDirectory, db)
    const opLogIds = getOplogIDsFromFileNames(files, checkPoint).sort((a: number, b: number) => a - b) // opLog must be processed in order.
    let expectedId = checkPoint + 1
    for (const opLogId of opLogIds) {
        if (opLogId != expectedId) {
            const detail = `missing oplog file ${expectedId}.json (next file is ${opLogId}.json)`
            const isLeading = opLogId == opLogIds[0]
            if (!isLeading || leadingGap == 'latch') throw latchOplogFault(db, collection, expectedId, detail)
            if (leadingGap == 'throw') throw oplogError(collection, expectedId, detail + ', the oplog may have been flushed concurrently', OPLOG_LEADING_GAP, 503)
        }
        expectedId = opLogId + 1
        let raw: string
        try {
            raw = String(await persist.readFile(dataDirectory, opLogId + '.json', db))
        } catch (err) {
            // A concurrent flush removing files, or a Windows sharing violation: not proof of corruption.
            throw oplogError(collection, opLogId, `cannot read ${opLogId}.json (${err?.code || err?.message})`, OPLOG_READ_ERROR, 503)
        }
        if (raw == '') throw latchOplogFault(db, collection, opLogId, `${opLogId}.json is empty`)
        let operation: Operation
        try {
            operation = JSON.parse(raw)
        } catch (err) {
            throw latchOplogFault(db, collection, opLogId, `${opLogId}.json is not valid JSON (${err?.message})`)
        }
        if (operation?.opLogId !== opLogId) throw latchOplogFault(db, collection, opLogId, `${opLogId}.json contains opLogId ${operation?.opLogId}`)
        func(operation, raw.length)
    }
}
// null means the checkpoint file is absent. A birthtime of 0 is a real value: fileStats uses 0 for any stat error, and HEAD depends on that.
const checkpointBirthtime = async function (db: DBConfig, collection: string): Promise<number | null> {
    const fileName = './checkpoint/' + collection + '/latest.json'
    if (!persist.existsSync(fileName, db)) return null
    return (await persist.fileStats(fileName, db)).birthtimeMs
}
/**
 * Initialize DB
 * Look for the latest checkpoint, load it when available
 * Look for operations in the opLog folder that happened after the latest checkpoint was made
 */
const initStartupDB = async function (db: DBConfig, collection: string) {
    const dataFiles = db.dataFiles
    const collectionId = dataFiles + '/' + collection
    const dataDirectory = './checkpoint/' + collection
    let checkPoint = 0

    // We're entering a critical section here that should not run concurrently.
    let mutex: MutexInterface = startupDB[collectionId]?.lock
    if (!mutex?.acquire) {
        mutex = new Mutex()
        startupDB[collectionId] = tools.deepCopy(tools.EMPTY_COLLECTION)
        startupDB[collectionId].lock = mutex
        startupDB[collectionId].lastAccessed = new Date().getTime()
    }
    const release = await mutex.acquire()
    let finishedLoading = false
    try {
        throwIfFaulty(db, collection) // latched while we were waiting for the lock
        // We got the lock so we know we're the only one running this code now.
        // First check if the data we're after isn't already there (then someone else had the lock first and finished the work and we don't do anything)
        // Under high load, startupDB[collectionId] sometimes does not exist. startupDBGC might have kicked it out so we check here for !startupDB[collectionId]
        if (!startupDB[collectionId] || (!startupDB[collectionId].loading && !startupDB[collectionId].finishedLoading)) {
            debugLogger('Locked ' + collection)
            if (!startupDB[collectionId]) startupDB[collectionId] = tools.deepCopy(tools.EMPTY_COLLECTION)

            startupDB[collectionId].lock = mutex
            startupDB[collectionId].loading = true
            startupDB[collectionId].finishedLoading = false
            startupDB[collectionId].lastAccessed = new Date().getTime()

            // Taken before the checkpoint and the oplog are read. A flush replaces the file, so a later birthtime means that what we read is stale.
            const birthtime = await checkpointBirthtime(db, collection)
            try {
                const raw = <string>(<unknown>await persist.readFile(dataDirectory, 'latest.json', db))
                // This contains a previously saved checkpoint
                const parsed = JSON.parse(raw)
                const isArray = parsed?.options?.storageType == 'array'
                if (isArray ? !Array.isArray(parsed?.data) : typeof parsed?.data != 'object' || parsed?.data === null) {
                    // Do not replay the oplog onto it: that fails on every request with a TypeError. Restore latest.json from a numbered checkpoint.
                    const err: any = new Error(`${dataDirectory}/latest.json has no ${isArray ? 'array ' : ''}data`)
                    err.statusCode = 503
                    throw err
                }
                startupDB[collectionId] = parsed
                startupDB[collectionId].length = raw.length
            } catch (err: any) {
                if (err?.code == 'ENOENT') {
                    // The latest checkpoint is missing. If numbered checkpoints exist, a flush did not complete:
                    // treating this as an empty collection would lose data when the next flush overwrites it.
                    const checkpointFiles = await persist.readdir(dataDirectory, db)
                    if (checkpointFiles.some((file: string) => /^\d+\.json$/.test(file))) {
                        err.statusCode = 503
                        throw err
                    }
                    // Pretend that there is an empty collection
                    startupDB[collectionId] = tools.deepCopy(tools.EMPTY_COLLECTION)
                } else {
                    // Non-ENOENT checkpoint load errors are treated as transient storage failures.
                    // Returning empty data here can lead to an empty checkpoint being created later.
                    err.statusCode = 503
                    throw err
                }
            }

            startupDB[collectionId].lock = mutex
            checkPoint = startupDB[collectionId].checkPoint || 0
            startupDB[collectionId].checkpointBirthtime = birthtime
            usedBytesInMemory += startupDB[collectionId].length
            const applyLoadedOperation = function (operation: Operation, length: number) {
                startupDB[collectionId].nextOpLogId = operation.opLogId + 1
                applyCRUDoperation(operation, db, length)
            }
            const dropLoadedCollection = function () {
                // A latched fault already removed the collection and its bytes.
                if (startupDB[collectionId]) usedBytesInMemory -= startupDB[collectionId].length || 0
            }
            try {
                await processOplog(collection, db, checkPoint, applyLoadedOperation)
            } catch (err) {
                // A missing prefix with an unchanged checkpoint is a capped oplog: the deleted files are not coming back.
                // A changed birthtime means a flush replaced the snapshot while we were listing. The retry reads the new one.
                if (err?.code != OPLOG_LEADING_GAP || (await checkpointBirthtime(db, collection)) !== birthtime) {
                    dropLoadedCollection()
                    throw err
                }
                try {
                    await processOplog(collection, db, checkPoint, applyLoadedOperation, 'ignore')
                } catch (replayErr) {
                    dropLoadedCollection()
                    throw replayErr
                }
                if ((await checkpointBirthtime(db, collection)) !== birthtime) {
                    dropLoadedCollection()
                    throw err
                }
            }
        } else {
            debugLogger('Locked... no need to retrieve', collection)
        }
        finishedLoading = true
    } finally {
        if (startupDB[collectionId]) {
            startupDB[collectionId].loading = false
            startupDB[collectionId].finishedLoading = finishedLoading
        }
        release() // Release the lock!
        debugLogger('Released ' + collection)
    }
}

const loadCollection = async function (db: DBConfig, collection: string): Promise<boolean> {
    const collectionId = db.dataFiles + '/' + collection
    throwIfFaulty(db, collection)
    if (!startupDB[collectionId] || startupDB[collectionId].loading || !startupDB[collectionId].finishedLoading) await initStartupDB(db, collection)
    if (!startupDB[collectionId]?.data) return false
    startupDB[collectionId].lastAccessed = new Date().getTime()
    return true
}

/*
 * Array collections have no ids, so a write never needs their data. Their manifest (checkpoint/<collection>/manifest.json)
 * holds everything a write does need. When the data is not in memory, a write loads only the manifest and appends to the oplog.
 * The manifest is never used to load data: latest.json plus the oplog remain the source of truth.
 * The next opLogId is the highest of the manifest's and the oplog's, so the manifest only needs to be rewritten by a flush,
 * before it removes oplog files.
 */
const isArrayCollection = (entry: Collection | undefined) => entry?.options?.storageType == 'array'
const isDataLoaded = (entry: Collection | undefined) => Boolean(entry?.data && entry.finishedLoading && !entry.manifestOnly)

const manifestOf = function (entry: Collection, overrides: object = {}) {
    return {
        checkPoint: entry.checkPoint || 0,
        nextOpLogId: entry.nextOpLogId,
        savedAt: entry.savedAt || 0,
        lastModified: entry.lastModified || 0,
        options: entry.options,
        ...overrides,
    }
}

// Replace a cache entry with a data-less one. Keeps the lock, so it stays serialized with writes and flushes.
const toManifestOnlyEntry = function (collectionId: string, entry: Collection) {
    if (entry.data && !entry.manifestOnly) usedBytesInMemory -= entry.length || 0
    startupDB[collectionId] = <Collection>(<unknown>{
        ...tools.deepCopy({ ...tools.EMPTY_COLLECTION, lock: {} }),
        ...manifestOf(entry),
        lock: entry.lock,
        data: undefined,
        lastAccessed: entry.lastAccessed,
        manifestOnly: true,
    })
}

/**
 * Put a data-less entry for an array collection in the cache, seeded from its manifest.
 * Returns false when that is not possible (no manifest, not an array collection, or the data is loaded or loading):
 * the caller then loads the collection as before.
 */
const loadManifest = async function (db: DBConfig, collection: string): Promise<boolean> {
    const collectionId = db.dataFiles + '/' + collection
    throwIfFaulty(db, collection)
    if (startupDB[collectionId]?.manifestOnly) return true
    let mutex: MutexInterface = startupDB[collectionId]?.lock
    if (!mutex?.acquire) {
        mutex = new Mutex()
        startupDB[collectionId] = tools.deepCopy(tools.EMPTY_COLLECTION)
        startupDB[collectionId].lock = mutex
        startupDB[collectionId].lastAccessed = new Date().getTime()
    }
    const release = await mutex.acquire()
    try {
        throwIfFaulty(db, collection) // latched while we were waiting for the lock
        const entry = startupDB[collectionId]
        if (!entry || entry.lock !== mutex) return false // evicted or cleared while we waited
        if (entry.manifestOnly) return true
        if (entry.loading || entry.finishedLoading) return false
        const manifest = await persist.readManifest(collection, db)
        if (manifest?.options?.storageType != 'array' || typeof manifest.nextOpLogId != 'number') return false
        const lastOplogId = await persist.mostRecentFile('./oplog/' + collection, db)
        startupDB[collectionId] = <Collection>(<unknown>{
            ...tools.deepCopy({ ...tools.EMPTY_COLLECTION, lock: {} }),
            checkPoint: manifest.checkPoint || 0,
            nextOpLogId: Math.max(manifest.nextOpLogId, lastOplogId + 1),
            savedAt: manifest.savedAt || 0,
            lastModified: manifest.lastModified || 0,
            options: manifest.options,
            lock: mutex,
            data: undefined,
            lastAccessed: new Date().getTime(),
            manifestOnly: true,
        })
        return true
    } finally {
        release()
    }
}

/**
 * An array collection that was loaded only for the current operation: write its manifest and drop its data.
 * Runs under the collection lock, so the manifest can never lag behind a flush that removes oplog files.
 * A failing manifest write is not fatal: the data stays in memory and the next load tries again.
 */
const releaseArrayCollection = async function (db: DBConfig, collection: string) {
    const collectionId = db.dataFiles + '/' + collection
    const entry = startupDB[collectionId]
    if (!isArrayCollection(entry) || !isDataLoaded(entry) || !entry.lock?.acquire) return
    const release = await entry.lock.acquire()
    try {
        if (startupDB[collectionId] !== entry || !isDataLoaded(entry)) return
        await persist.writeManifest(collection, manifestOf(entry), db)
        toManifestOnlyEntry(collectionId, entry)
    } catch (err) {
        console.error(`STARTUPDB cannot write manifest for ${collection}: ${err?.message}`)
    } finally {
        release()
    }
}

/**
 * Prepare a collection for a write. Array collections whose data is not in memory get a data-less entry from their manifest.
 * Without a manifest they are loaded once, given a manifest and released again, so the next write does not need the data.
 * Other collections are loaded as before. Returns false when the collection cannot be loaded.
 */
const loadCollectionForWrite = async function (db: DBConfig, collection: string): Promise<boolean> {
    const collectionId = db.dataFiles + '/' + collection
    const before = startupDB[collectionId]
    const inUse = isDataLoaded(before) || Boolean(before?.loading)
    if (!inUse && (await loadManifest(db, collection))) return true
    if (!(await loadCollection(db, collection))) return false
    if (!inUse) await releaseArrayCollection(db, collection)
    return true
}

const dbGetCollectionMeta = async function (db: DBConfig, collection: string): Promise<CollectionMeta | undefined> {
    if (!(await loadCollectionForWrite(db, collection))) return undefined
    const entry = startupDB[db.dataFiles + '/' + collection]
    if (!entry) return undefined
    return { checkPoint: entry.checkPoint || 0, nextOpLogId: entry.nextOpLogId, savedAt: entry.savedAt || 0, options: entry.options || {} }
}

/**
 * The complete oplog entries of a collection since its checkpoint, in order. Unlike the HTTP read (?fromOpLogId=),
 * update and patch entries keep their oldData. Serialized with writes and flushes, so the result is a consistent tail.
 * Never loads the data of an array collection.
 */
const dbReadOplog = async function (db: DBConfig, collection: string): Promise<Array<Operation>> {
    const collectionId = db.dataFiles + '/' + collection
    if (!(await loadCollectionForWrite(db, collection))) return []
    const entry = startupDB[collectionId]
    if (!entry?.lock?.acquire) return []
    const operations: Array<Operation> = []
    const release = await entry.lock.acquire()
    try {
        const current = startupDB[collectionId] || entry // a flush while we waited moved the checkpoint
        await processOplog(collection, db, current.checkPoint || 0, (operation: Operation) => operations.push(operation))
    } finally {
        release()
    }
    return operations
}
const OUT_OF_ORDER = 'OUT_OF_ORDER'

// The fromOpLogId of a write: the last oplog entry its sender knew. Without one, a write is applied as it comes.
const expectedOpLogIdOf = (query: any): number | undefined => (query?.fromOpLogId ? parseInt(query.fromOpLogId) : undefined)

const isInOrder = (entry: Collection, expectedOpLogId: number | undefined) =>
    expectedOpLogId === undefined || tools.orderOf(expectedOpLogId, entry.checkPoint || 0, entry.nextOpLogId) == 'current'

/**
 * Collect the oplog entries after fromOpLogId as they are sent to a client: update and patch entries without their oldData.
 * tooOld: a flush removed entries the client has not seen, so the rest is of no use to it.
 */
const oplogSince = async function (db: DBConfig, collection: string, fromOpLogId: number) {
    const opLog: Array<any> = []
    let tooOld = true
    // A leading gap is the 'too old' case: the client's fromOpLogId says nothing about the current checkpoint
    await processOplog(
        collection,
        db,
        fromOpLogId,
        function (operation: Operation) {
            if (operation.opLogId == fromOpLogId + 1) tooOld = false
            if (operation.operation == OperationType.PATCH || operation.operation == OperationType.UPDATE) {
                opLog.push({ operation: operation.operation, collection: operation.collection, data: operation.data, opLogId: operation.opLogId, timestamp: operation.timestamp })
            }
            if (operation.operation == OperationType.CREATE || operation.operation == OperationType.DELETE) {
                opLog.push(operation)
            }
        },
        'ignore'
    )
    return { opLog, tooOld: tooOld && opLog.length > 0 }
}

/**
 * The answer to a write that is not based on the latest state of its collection. Nothing was written.
 * 409 with the entries the sender missed, or 404 when they are gone and the sender has to load the collection again.
 */
const refuseOutOfOrder = async function (db: DBConfig, collection: string, fromOpLogId: number): Promise<DBResponse> {
    if (isNaN(fromOpLogId)) return { statusCode: 400, message: { error: 'fromOpLogId is not a number', errorId: 'b7Jx0QeW4sUf' } }
    const loadAgain = { statusCode: 404, message: { error: 'fromOpLogId is too old, load the collection again', errorId: 'Hn5cV2yKp9Ad' } }
    const entry = startupDB[db.dataFiles + '/' + collection]
    if (!entry || tools.orderOf(fromOpLogId, entry.checkPoint || 0, entry.nextOpLogId) == 'tooOld') return loadAgain
    const { opLog, tooOld } = await oplogSince(db, collection, fromOpLogId)
    if (tooOld || opLog.length == 0) return loadAgain // flushed while we were reading
    return { statusCode: 409, message: { error: 'The collection changed since fromOpLogId, nothing was written', errorId: 'q3ZrT8wLm1Xc', opLog } }
}

/**
 * Write to the oplog, unless the collection moved on since expectedOpLogId: then nothing is written and the refusal is returned.
 */
const writeInOrder = async function (operation: Operation, db: DBConfig, expectedOpLogId: number | undefined): Promise<DBResponse | undefined> {
    try {
        await writeOperationToOpLog(operation, db, expectedOpLogId)
    } catch (err) {
        if (err?.code != OUT_OF_ORDER) throw err
        return refuseOutOfOrder(db, operation.collection, <number>expectedOpLogId)
    }
}

const writeOperationToOpLog = async function (operation: Operation, db: DBConfig, expectedOpLogId?: number) {
    const dataFiles = db.dataFiles
    const collection = operation.collection
    const collectionId = dataFiles + '/' + collection
    const mutex: MutexInterface = startupDB[collectionId]?.lock
    const release = await mutex.acquire()
    try {
        // The id is taken inside the lock and only consumed after the file has been written:
        // a failed write leaves no gap, and nobody else can pick the same id in the meantime.
        const entry = startupDB[collectionId]
        if (!entry) throw Object.assign(new Error(`Collection ${collection} left the cache while writing to the oplog`), { statusCode: 500 })
        // Checked inside the lock: of two writes based on the same state, only the first is in order.
        if (!isInOrder(entry, expectedOpLogId)) throw Object.assign(new Error(`Write to ${collection} is out of order`), { code: OUT_OF_ORDER })
        const oplogId = entry.nextOpLogId
        const date = new Date()
        operation.opLogId = oplogId
        operation.timestamp = {
            unixTimeStamp: date.getTime(),
            timeStamp: logDateFormat(date),
        }
        try {
            // Never overwrite an oplog file. If <oplogId>.json exists, our idea of the next id is wrong, whatever the reason.
            await persist.writeNewFile('./oplog/' + collection, oplogId + '.json', JSON.stringify(operation), db)
        } catch (err) {
            if (err?.code == persist.OPLOG_FILE_EXISTS) {
                // The id is not consumed, so every retry hits the same file and fails again until the cause is gone.
                // The log is the feedback: repeated rejections tell us the problem is still there.
                console.error(`STARTUPDB OPLOG CONFLICT: write rejected, collectionId ${collectionId}, oplogId ${oplogId}`)
                const error = `Oplog fault in collection '${collection}' at opLogId ${oplogId}: ${oplogId}.json already exists`
                err.body = { error, collection, opLogId: oplogId, errorId: persist.OPLOG_FILE_EXISTS }
            }
            if (err && typeof err == 'object' && !err.statusCode) err.statusCode = 500
            throw err
        }
        entry.nextOpLogId = oplogId + 1
    } finally {
        release()
    }
}

const startupDBGC = function (options: any): number {
    let deletedCollections = 0
    const threshold = options?.testing ? 2048 : MAX_BYTES_IN_MEMORY
    if (usedBytesInMemory < threshold) return deletedCollections
    // Remove least recently used collections
    const orderedCollections = Object.keys(startupDB)
        .map((collection) => ({ collection: collection, lastAccessed: startupDB[collection].lastAccessed }))
        .sort((a, b) => a.lastAccessed - b.lastAccessed)

    let indexOfCollectionToDelete = 0
    do {
        const collectionToDelete = orderedCollections[indexOfCollectionToDelete++]?.collection
        // Skip collections with a locked mutex: deleting one also deletes its lock, which would
        // let other operations enter the critical section an in-flight flush/init still occupies
        if (collectionToDelete && startupDB[collectionToDelete]?.data && !startupDB[collectionToDelete].lock?.isLocked?.()) {
            usedBytesInMemory -= startupDB[collectionToDelete].length
            delete startupDB[collectionToDelete]
            deletedCollections++
        }
    } while (usedBytesInMemory >= (threshold * (100 - GC_SWEEP_PERCENTAGE)) / 100 && indexOfCollectionToDelete < orderedCollections.length)
    return deletedCollections
}

const invalidCollectionName = () => ({ statusCode: 400, message: { error: 'Invalid collection name', errorId: 'Xr4tVq8LmZ2e' } })

const dbExecuteDBAcommand = async function (req: Req, query: any, context: any) {
    const command = query.command
    if (command === undefined || !(command in dbaCommands)) return { statusCode: 400, message: { error: 'unknown command:' + command, errorId: '7WMWWvtJbE6P' } }
    // purgeOplog, clearCache and opLogHealthCheck accept '*' or a comma separated list of collections
    const collection = query.collection
    if (collection && collection != '*' && !String(collection).split(',').every(tools.isValidCollectionName)) return invalidCollectionName()
    return await dbaCommands[command](req, query, context)
}

const executeDBAcommand = async function (req: Req, res: Res, next: NextFunction, preHooks, postHooks) {
    let error = { statusCode: 0, data: {}, message: '', headers: {} }
    try {
        for (const beforeFn of preHooks) {
            error = await beforeFn(req, res, next, req.startupDB.collection)
            if (error.statusCode != 0) return res.status(error.statusCode).send(error.data)
        }
        let response = await dbExecuteDBAcommand(req, req.body, dbaContext())
        if (response.statusCode) return res.status(response.statusCode).send(response.message)
        for (const afterFn of postHooks) response = await afterFn(req, response)
        return res.send(response)
    } catch (e) {
        return res.status(e?.statusCode || 500).send(e?.body || '')
    }
}
const dbaContext = () => ({
    usedBytesInMemory,
    MAX_BYTES_IN_MEMORY,
    startupDB,
    initStartupDB,
    startupDBGC,
    faultyCollections,
    latchOplogFault,
    isDataLoaded,
    manifestOf,
    toManifestOnlyEntry,
    checkpointBirthtime,
})
/**
 * Send the oplog starting from the given opLogId as an array op operations
 * This will allow a client to update it's remote copy of the database
 */
const sendOpLog = async function (req: Req, res: Res, next: NextFunction, fromOpLogId: number) {
    const collection = req.startupDB.collection
    if (isNaN(fromOpLogId)) return res.sendStatus(400)
    throwIfFaulty(req.startupDB, collection)

    // When a client has old data and requests an opLogId that has been deleted (due to flush), we respond with a 404 signalling the client to reload
    const { opLog, tooOld } = await oplogSince(req.startupDB, collection, fromOpLogId)
    if (tooOld) return res.sendStatus(404)
    return res.send(opLog)
}
const getHeaders = function (collectionId: string) {
    return {
        'x-last-checkpoint-time': startupDB[collectionId].savedAt || 0,
        'x-last-oplog-id': startupDB[collectionId].nextOpLogId - 1,
    }
}
const getOfflineHeaders = async function (collection: string, db: DBConfig) {
    return {
        'x-last-checkpoint-time': (await persist.fileStats('./checkpoint/' + collection + '/latest.json', db)).birthtimeMs,
        'x-last-oplog-id': (await persist.mostRecentFile('./oplog/' + collection, db)) || -1,
        'Content-Type': 'application/json',
    }
}
/**
 *
 * Get metadata about objects from a given collection.
 *
 */
const dbGetHeaders = async function (db: DBConfig, collectionId: string) {
    return { headers: await getOfflineHeaders(collectionId, db) }
}

/**
 *
 * Get objects from a given collection.
 * Load the collection in memory if needed
 *
 * Return 200: one object if queried by id, otherwise an array of objects
 * Return 400: when the query is malformed
 * Return 404: when the collection does not exist
 *
 * @query param id: retrieve one document by id
 * @query param filter: retrieve multiple documents according to filter
 *       (see https://www.npmjs.com/package/filtrex)
 */
const dbGetObjects = async function (db: DBConfig, collection: string, payload: ArrayOfDBDataObjects, query = {}): Promise<DBResponse> {
    const collectionId = db.dataFiles + '/' + collection
    const id = query['id']
    const filter = query['filter']
    const returnType = (query['returnType'] || 'array').toLowerCase()
    const limit = parseInt(query['limit']) || 0
    const offset = parseInt(query['offset']) || 0
    if (!(await loadCollection(db, collection))) return { statusCode: 500, message: { error: 'Cannot load resource', errorId: '7d91kl3nw5z0' } }

    const headers = getHeaders(collectionId)
    if (id) {
        if (!startupDB[collectionId].data[id]) return { statusCode: 404, message: { error: `Id (${id}) not found`, errorId: '7qMhSaYDj7Vg' } }
        return { statusCode: 200, data: startupDB[collectionId].data[id] }
    } else if (filter) {
        try {
            myFilter = compileExpression(filter, filtrexOptions)
        } catch (err) {
            return { statusCode: 400, message: { error: '<p style="font-family:\'Courier New\'">' + err.message.replace(/\n/g, '<br>') + '</p>', errorId: 'is9IBEetHorq' } }
        }
        const filteredIds = Object.keys(startupDB[collectionId].data).filter((id) => myFilter(startupDB[collectionId].data[id]))
        const filteredArray = filteredIds.map((id) => startupDB[collectionId].data[id])
        if (limit) return { statusCode: 200, data: filteredArray.slice(offset, offset + limit) }
        else return { statusCode: 200, data: filteredArray }
    } else {
        // Return entire collection
        switch (returnType) {
            case 'object':
                return { statusCode: 200, data: startupDB[collectionId].data, headers: headers }
            case 'tally':
                return { statusCode: 200, data: { tally: Object.keys(startupDB[collectionId].data).length }, headers: headers }
            default:
                if (limit)
                    return {
                        statusCode: 200,
                        data: Object.keys(startupDB[collectionId].data)
                            .map((id) => startupDB[collectionId].data[id])
                            .slice(offset, offset + limit),
                        headers: headers,
                    }
                else return { statusCode: 200, data: Object.keys(startupDB[collectionId].data).map((id) => startupDB[collectionId].data[id]), headers: headers }
        }
    }
}

const getRawCheckpoint = function (req: Req, res: Res, next: NextFunction, collection: string, fileName: string) {
    const db = req.startupDB
    const dataDirectory = './checkpoint/' + collection
    res.set('Content-Type', 'application/json')
    // pipeline (unlike pipe) destroys the read stream when the response closes prematurely,
    // so disconnecting clients cannot leak file handles that keep the checkpoint 'in use'
    pipeline(fs.createReadStream(path.join(db.dataFiles, dataDirectory, fileName)), res, (err) => {
        if (err) debugLogger('Error streaming checkpoint', err)
    })
    return
}
const rawCheckpointExists = async function (req: Req, res: Res, next: NextFunction, collection: string, fileName: string) {
    const db = req.startupDB
    const x = persist.existsSync('./checkpoint/' + collection + '/' + fileName, db)
    return x
}
/**
 *
 * Delete one or more objects from a given collection.
 *
 * Create an entry in the opLog
 * Apply the delete CRUD operation
 *
 * Return 200: the 'old' object(s)
 * Return 400: if no id or fiter is specified
 */
const dbDeleteObjects = async function (db: DBConfig, collection: string, payload: ArrayOfDBDataObjects, query = <any>{}): Promise<DBResponse> {
    const dataFiles = db.dataFiles
    const collectionId = dataFiles + '/' + collection
    const id = query['id']
    const filter = query['filter']
    if (!(await loadCollection(db, collection))) return { statusCode: 500, message: { error: 'Cannot load resource', errorId: 'nw57d91kl3z0' } }

    const expectedOpLogId = expectedOpLogIdOf(query)
    if (!isInOrder(startupDB[collectionId], expectedOpLogId)) return refuseOutOfOrder(db, collection, <number>expectedOpLogId)
    if (startupDB[collectionId]?.options?.storageType == 'array') return { statusCode: 409, message: { error: 'Cannot delete from an array collection', errorId: 'MPqDs0QgPc8g' } }
    let oldData = <ArrayOfDBDataObjects>[]
    if (id) {
        if (!startupDB[collectionId].data[id]) return { statusCode: 200 }
        oldData = [startupDB[collectionId].data[id]]
    } else if (filter) {
        try {
            myFilter = compileExpression(filter, filtrexOptions)
        } catch (err) {
            return { statusCode: 400, message: { error: '<p style="font-family:\'Courier New\'">' + err.message.replace(/\n/g, '<br>') + '</p>', errorId: 'is9IBEetHorq' } }
        }
        const filteredIds = Object.keys(startupDB[collectionId].data).filter((id) => myFilter(startupDB[collectionId].data[id]))
        oldData = filteredIds.map((id) => startupDB[collectionId].data[id])
    } else {
        return { statusCode: 400, message: { error: 'No id or filter specified', errorId: 'lMeRiqyICPbU' } }
    }
    const operation = {
        operation: OperationType.DELETE,
        collection: collection,
        oldData: oldData,
        opLogId: 0,
        data: [],
        timestamp: {
            unixTimeStamp: 0,
            timeStamp: '',
        },
    }
    const refused = await writeInOrder(operation, db, expectedOpLogId)
    if (refused) return refused
    applyCRUDoperation(operation, db, db.contentLength)
    return { statusCode: 200, data: query?.returnType != 'tally' ? oldData : { tally: oldData.length }, operation }
}

/**
 *
 * Update one or more objects in a given collection. Create them if they don't exist
 *
 * Create an entry in the opLog
 * Apply the update CRUD operation
 *
 * Return 200: the 'old' objects
 */
const dbUpdateObjects = async function (db: DBConfig, collection: string, payload: ArrayOfDBDataObjects, query = <any>{}): Promise<DBResponse> {
    const dataFiles = db.dataFiles
    const collectionId = dataFiles + '/' + collection
    // An array collection is rejected below; its manifest is enough to find that out
    if (!(await loadCollectionForWrite(db, collection))) return { statusCode: 500, message: { error: 'Cannot load resource', errorId: 'n1kl3z0w57d9' } }

    const expectedOpLogId = expectedOpLogIdOf(query)
    if (!isInOrder(startupDB[collectionId], expectedOpLogId)) return refuseOutOfOrder(db, collection, <number>expectedOpLogId)
    if (startupDB[collectionId]?.options?.storageType == 'array') return { statusCode: 409, message: { error: 'Cannot update an array collection', errorId: 'S7lC7Y1ffWp8' } }
    addIdsToItemsThatHaveNone(payload)

    const oldData = getObjectsForIdsInPayload(payload, startupDB[collectionId].data)
    if (typeof db.options.addTimeStamps == 'function') {
        const addTimeStamps = db.options.addTimeStamps
        for (const item of payload)
            if (!startupDB[collectionId].data[item.id]) addTimeStamps('created', item)
            else addTimeStamps('modified', item, startupDB[collectionId].data[item.id])
    }
    if (typeof db.options.validator == 'function') {
        const errors = validateDocuments(db.options.validator, collection, payload)
        if (errors.statusCode > 0) return errors
    }
    const operation = {
        operation: OperationType.UPDATE,
        collection: collection,
        oldData: oldData,
        data: payload,
        opLogId: 0,
        timestamp: {
            unixTimeStamp: 0,
            timeStamp: '',
        },
    }
    const refused = await writeInOrder(operation, db, expectedOpLogId)
    if (refused) return refused
    applyCRUDoperation(operation, db, db.contentLength)
    return { statusCode: 200, data: query?.returnType != 'tally' ? payload : { tally: payload.length }, operation }
}

/**
 *
 * Update one or more objects in a given collection by applying the patches in the body
 *
 * Create an entry in the opLog
 * Apply the patch CRUD operation
 *
 * Return 200: the original POST body
 * Return 400: if one of the object does not exit or an id is missing from the request
 */
const dbPatchObjects = async function (db: DBConfig, collection: string, payload: ArrayOfDBDataObjects, query = <any>{}): Promise<DBResponse> {
    const dataFiles = db.dataFiles
    const collectionId = dataFiles + '/' + collection
    if (!(await loadCollection(db, collection))) return { statusCode: 500, message: { error: 'Cannot load resource', errorId: 'l3z0w57n1kd9' } }

    const expectedOpLogId = expectedOpLogIdOf(query)
    if (!isInOrder(startupDB[collectionId], expectedOpLogId)) return refuseOutOfOrder(db, collection, <number>expectedOpLogId)
    if (startupDB[collectionId]?.options?.storageType == 'array')
        return { statusCode: 409, message: { error: 'Cannot apply patch to an array collection', errorId: 'ZCssBbz1nevT' } }
    addIdsToItemsThatHaveNone(payload)

    const oldData = getObjectsForIdsInPayload(payload, startupDB[collectionId].data)
    const operation = {
        operation: OperationType.PATCH,
        collection: collection,
        oldData: oldData,
        data: payload,
        opLogId: 0,
        timestamp: {
            unixTimeStamp: 0,
            timeStamp: '',
        },
    }
    // We're a bit lazy here. We should have checked wheter all the patches could be applied, instead, we let applyCRUDoperation figure it out.
    // If an error occurs, we don't write this update to the oplog. Worstcase scenario, we'll loose this patch in case of a DB crash
    try {
        const dbResponse = applyCRUDoperation(operation, db, db.contentLength)
        if (dbResponse?.statusCode != 200) return dbResponse
    } catch (e) {
        return { statusCode: 400, message: { error: 'Could not apply all patches', errorId: 'PUpDKuw4NqyU' } }
    }
    // The patch is already applied in memory. If the oplog write fails (a rejected duplicate id, disk error) the client gets an error,
    // so the patch must not stay behind in memory: it would be served and checkpointed without ever having been persisted.
    const applied = payload.map((item) => startupDB[collectionId].data[item.id])
    try {
        await writeOperationToOpLog(operation, db, expectedOpLogId)
    } catch (err) {
        const data = startupDB[collectionId]?.data
        if (data) {
            payload.forEach((item, i) => {
                if (data[item.id] !== applied[i]) return // modified by someone else in the meantime, leave it alone
                const previous = oldData.find((old) => old.id == item.id)
                if (previous) data[item.id] = previous
                else delete data[item.id]
            })
        }
        // Another write got the lock first: this patch was computed from a state that is no longer the latest
        if (err?.code == OUT_OF_ORDER) return refuseOutOfOrder(db, collection, <number>expectedOpLogId)
        throw err
    }
    return { statusCode: 200, data: query?.returnType != 'tally' ? payload : { tally: payload.length }, operation }
}

/**
 *
 * Create one or more objects in a given collection.
 * Load the collection in memory if needed
 *
 * If the id property is missing from an pbject, create one
 *
 * Create an entry in the opLog
 * Apply the create CRUD operation
 *
 * Return 200: the documents just created
 * Return 400: if one of the object does already exits
 */
const dbCreateObjects = async function (db: DBConfig, collection: string, payload: ArrayOfDBDataObjects, query = <any>{}): Promise<DBResponse> {
    const dataFiles = db.dataFiles
    const collectionId = dataFiles + '/' + collection
    // An array collection needs no data to be written to: when it is not in memory, only its manifest is loaded
    if (!(await loadCollectionForWrite(db, collection))) return { statusCode: 500, message: { error: 'Cannot load resource', errorId: 'l57n3z0w19dk' } }

    const expectedOpLogId = expectedOpLogIdOf(query)
    if (!isInOrder(startupDB[collectionId], expectedOpLogId)) return refuseOutOfOrder(db, collection, <number>expectedOpLogId)
    if (startupDB[collectionId]?.options?.storageType != 'array') {
        if (anyObjectIdExistsInCollection(payload, startupDB[collectionId].data))
            return { statusCode: 409, message: { error: "One or more id's already exist", errorId: '9s0UuxMbjK4x' } }
        addIdsToItemsThatHaveNone(payload)
        if (typeof db.options.addTimeStamps == 'function') {
            const addTimeStamps = db.options.addTimeStamps
            for (const item of payload) addTimeStamps('created', item)
        }
    }
    if (typeof db.options.validator == 'function') {
        const errors = validateDocuments(db.options.validator, collection, payload)
        if (errors.statusCode > 0) return errors
    }
    const operation = {
        operation: OperationType.CREATE,
        collection: collection,
        data: payload,
        opLogId: 0,
        timestamp: {
            unixTimeStamp: 0,
            timeStamp: '',
        },
    }
    const refused = await writeInOrder(operation, db, expectedOpLogId)
    if (refused) return refused
    const entry = startupDB[collectionId]
    if (isArrayCollection(entry)) {
        // Keep loaded data in sync, but a write does not count as use: the garbage collector may still evict it
        if (isDataLoaded(entry)) {
            const lastAccessed = entry.lastAccessed
            applyCRUDoperation(operation, db, db.contentLength)
            entry.lastAccessed = lastAccessed
        }
    } else applyCRUDoperation(operation, db, db.contentLength)
    return { statusCode: 200, data: query?.returnType != 'tally' ? payload : { tally: payload.length }, operation }
}

const processMethod = async function (
    req: Req,
    res: Res,
    next: NextFunction,
    collection: string,
    query: any,
    preHooks: DBbeforeHookFunction[],
    method: Function,
    postHooks: DBafterHookFunction[]
) {
    let response = { statusCode: 0, data: {}, message: '', headers: {} } as DBResponse
    try {
        for (const beforeFn of preHooks) {
            response = await beforeFn(req, res, next, req.startupDB.collection)
            if (response?.statusCode >= 300) return res.status(response.statusCode).send(response.data)
            if (response?.statusCode != 0) break
        }
        if (response?.statusCode == 0) {
            if (req.method == 'GET' && query['fromOpLogId']) return await sendOpLog(req, res, next, parseInt(query['fromOpLogId']))
            if (req.method == 'GET' && query.returnType?.toLowerCase() == 'checkpoint') {
                if (await rawCheckpointExists(req, res, next, collection, 'latest.json')) return getRawCheckpoint(req, res, next, collection, 'latest.json')
                return res.status(200).send({ lastAccessed: 0, lastModified: 0, checkPoint: 0, nextOpLogId: 1, data: {}, savedAt: 0, length: 0 })
            }
            // Before-hooks already ran. A hook that returned a body (the v7 reports) never
            // reaches this write. A real create/update on a read-only server is still rejected.
            if (req.startupDB.options?.readOnly && req.method != 'GET' && req.method != 'HEAD') return res.sendStatus(403)
            response = await method(req.startupDB, collection, req.body, query)
        }
        for (const afterFn of postHooks) response = await afterFn(req, response)
        if (response.headers) res.set(response.headers)
        if (response.statusCode > 200) return res.status(response.statusCode).send(response.message)
        if (query['fromOpLogId']) return await sendOpLog(req, res, next, parseInt(query['fromOpLogId']))
    } catch (e) {
        // A latched fault is rethrown on every request: report it once, not on every retry
        if (!e?.reported) {
            console.error('STARTUPDB Error payload:', e?.response?.data?.error)
            console.error('STARTUPDB Full payload:', e?.response?.data)
            console.error('STARTUPDB Message:', e?.message)
            console.error('STARTUPDB Stack:', e?.stack)
            if (typeof req.startupDB.options.sentry?.captureException == 'function') req.startupDB.options.sentry.captureException(e)
            if (e?.latched) e.reported = true
        }
        return res.status(e?.statusCode || 500).send(e?.body || '')
    }
    if (!req.startupDB.options?.streamObjects || !response.data || typeof response.data == 'string') return res.send(response.data)
    res.set('Content-Type', 'application/json')
    if (Array.isArray(response.data)) {
        const jsonArrayStream = new streams.jsonArrayStream(response.data)
        jsonArrayStream.pipe(res)
        req.on('aborted', () => jsonArrayStream.destroy())
        res.on('close', () => jsonArrayStream.destroy())
        return
    }
    const jsonObjectStream = new streams.jsonObjectStream(response.data)
    jsonObjectStream.pipe(res)
    req.on('aborted', () => jsonObjectStream.destroy())
    res.on('close', () => jsonObjectStream.destroy())
}

const setupStartupDB = function (): DBConfig {
    const noop = async function (collection: string, payload: ArrayOfDBDataObjects): Promise<DBResponse> {
        return { statusCode: 0, data: {}, message: '', headers: {} } as DBResponse
    }
    const noopPullOplog = async function (collection: string): Promise<void> {
        return
    }
    const noopReadOplog = async function (collection: string): Promise<Array<Operation>> {
        return []
    }
    const noopExecuteDBAcommad = async function (payload: any): Promise<any> {
        return
    }
    const noopGetCollectionMeta = async function (collection: string): Promise<CollectionMeta | undefined> {
        return undefined
    }
    const noopHeadObjects = async function (collection: string): Promise<DBResponse> {
        return { statusCode: 0, headers: {} }
    }
    return {
        options: {},
        dataFiles: '',
        collection: '',
        contentLength: 0,
        createObjects: noop,
        getObjects: noop,
        updateObjects: noop,
        deleteObjects: noop,
        patchObjects: noop,
        executeDBAcommand: noopExecuteDBAcommad,
        pullOplog: noopPullOplog,
        readOplog: noopReadOplog,
        getCollectionMeta: noopGetCollectionMeta,
        headObjects: noopHeadObjects,
    }
}
/**
 * Implement the main Express middleware function.
 * Store data on disk in the location specified by options.dataFiles. (default: baserUrl)
 * Add the options object to the request (as dbOptions) so we can read it where we need it.
 */
const db = function (options: DBOptions) {
    return async function (req: Req, res: Res, next: NextFunction) {
        options = options || {}
        startupDBGC(options)
        options.dataFiles = options.dataFiles || path.join(process.cwd(), req.baseUrl)
        if (options.dataFiles[0] == '.') options.dataFiles = path.join(process.cwd(), options.dataFiles)

        const rootRoute = req.path == '/'
        if (!req.startupDB) req.startupDB = setupStartupDB()
        if (!req.startupDB.beforeGet) req.startupDB.beforeGet = []
        if (!req.startupDB.beforePost) req.startupDB.beforePost = []
        if (!req.startupDB.beforePatch) req.startupDB.beforePatch = []
        if (!req.startupDB.beforePut) req.startupDB.beforePut = []
        if (!req.startupDB.beforeDelete) req.startupDB.beforeDelete = []
        if (!req.startupDB.afterGet) req.startupDB.afterGet = []
        if (!req.startupDB.afterPost) req.startupDB.afterPost = []
        if (!req.startupDB.afterPatch) req.startupDB.afterPatch = []
        if (!req.startupDB.afterPut) req.startupDB.afterPut = []
        if (!req.startupDB.afterDelete) req.startupDB.afterDelete = []

        req.startupDB.options = options
        req.startupDB.dataFiles = options.dataFiles
        try {
            req.url = decodeURIComponent(req.url)
        } catch (err) {
            return res.sendStatus(400)
        }
        // Accept one trailing slash (/db/user/ == /db/user) so both forms share a single cached collection
        req.startupDB.collection = req.url.split('?')[0].substring(1).replace(/\/$/, '')
        if (!rootRoute && !tools.isValidCollectionName(req.startupDB.collection)) return res.sendStatus(400)

        // Define 'internal' CRUD functions that can be called from hooks functions
        req.startupDB.createObjects = async function (collection: string, payload: ArrayOfDBDataObjects) {
            if (options.readOnly) return res.sendStatus(403)
            if (!tools.isValidCollectionName(collection)) return invalidCollectionName()
            return dbCreateObjects(req.startupDB, collection, tools.ensureArray(payload))
        }
        req.startupDB.getObjects = async function (collection: string, query) {
            if (!tools.isValidCollectionName(collection)) return invalidCollectionName()
            return dbGetObjects(req.startupDB, collection, [], query)
        }
        req.startupDB.updateObjects = async function (collection: string, payload: ArrayOfDBDataObjects) {
            if (options.readOnly) return res.sendStatus(403)
            if (!tools.isValidCollectionName(collection)) return invalidCollectionName()
            return dbUpdateObjects(req.startupDB, collection, tools.ensureArray(payload))
        }
        req.startupDB.deleteObjects = async function (collection: string, payload: ArrayOfDBDataObjects) {
            if (options.readOnly) return res.sendStatus(403)
            if (!tools.isValidCollectionName(collection)) return invalidCollectionName()
            return dbDeleteObjects(req.startupDB, collection, tools.ensureArray(payload))
        }
        req.startupDB.patchObjects = async function (collection: string, payload: ArrayOfDBDataObjects) {
            if (options.readOnly) return res.sendStatus(403)
            if (!tools.isValidCollectionName(collection)) return invalidCollectionName()
            return dbPatchObjects(req.startupDB, collection, tools.ensureArray(payload))
        }
        // HEAD: reads the checkpoint and oplog files, never loads the collection
        req.startupDB.headObjects = async function (collection: string): Promise<DBResponse> {
            if (!tools.isValidCollectionName(collection)) return invalidCollectionName()
            return { statusCode: 200, ...(await dbGetHeaders(req.startupDB, collection)) }
        }
        req.startupDB.getCollectionMeta = async function (collection: string) {
            if (!tools.isValidCollectionName(collection)) return undefined
            return dbGetCollectionMeta(req.startupDB, collection)
        }
        req.startupDB.executeDBAcommand = async function (payload: any) {
            return dbExecuteDBAcommand(req, payload, dbaContext())
        }
        req.startupDB.readOplog = async function (collection: string): Promise<Array<Operation>> {
            if (!tools.isValidCollectionName(collection)) return []
            return dbReadOplog(req.startupDB, collection)
        }
        req.startupDB.pullOplog = async function (collection: string): Promise<void> {
            if (!tools.isValidCollectionName(collection)) return
            const db = req.startupDB
            const dataFiles = db.dataFiles
            const collectionId = dataFiles + '/' + collection
            // Secondary writers call this from hooks to apply oplog entries another process wrote to the shared folder.
            if (!(await loadCollection(db, collection))) return
            const entry = startupDB[collectionId]
            if (!entry?.data || !entry.lock?.acquire) return
            let flushedElsewhere = false
            // Serialized with writes and loads: two pulls must never replay the same operation twice
            const release = await entry.lock.acquire()
            try {
                if (startupDB[collectionId] !== entry || !entry.finishedLoading) return // evicted or reloaded while we waited, the next load reads the disk
                await processOplog(collection, db, entry.nextOpLogId - 1, function (operation: Operation, length: number) {
                    entry.nextOpLogId = operation.opLogId + 1
                    applyCRUDoperation(operation, db, length)
                })
                // Without newer oplog files there is no gap to see. Checked after the oplog, so a flush in between is not missed.
                flushedElsewhere = (await checkpointBirthtime(db, collection)) !== entry.checkpointBirthtime
            } catch (err) {
                if (err?.code != OPLOG_LEADING_GAP) throw err
                flushedElsewhere = true
            } finally {
                // Another process flushed operations we may not have seen into a newer checkpoint: reload from disk
                if (flushedElsewhere) {
                    entry.finishedLoading = false
                    usedBytesInMemory -= entry.length || 0
                }
                release()
            }
            if (flushedElsewhere) await loadCollection(db, collection)
        }

        const collection = req.startupDB.collection
        const query = req.query
        req.startupDB.contentLength = parseInt(req.headers['content-length'] || '0')
        if (req.method == 'GET' && rootRoute) {
            req.body = { command: 'list' }
            return await executeDBAcommand(req, res, next, req.startupDB.beforeGet, req.startupDB.afterGet)
        }
        if (req.method == 'GET') return await processMethod(req, res, next, collection, query, req.startupDB.beforeGet, dbGetObjects, req.startupDB.afterGet)
        if (req.method == 'HEAD') return await processMethod(req, res, next, collection, query, [], dbGetHeaders, [])

        // Be strict about what we consume. Read-only used to reject here, before before-hooks,
        // so a POST whose hook only computes a response (and never writes) could not run.

        if (req.method != 'DELETE' && req.headers['content-type'] != 'application/json' && req.headers['content-type'] != 'application/json;charset=UTF-8')
            return res.sendStatus(400)

        if (req.method == 'POST' && rootRoute) {
            // clearCache only drops this process's memory. A read-only worker must still
            // accept it so a purge on the primary can reset every process.
            const clearCache = req.body?.command === 'clearCache'
            if (options.readOnly && !clearCache) return res.sendStatus(403)
            return await executeDBAcommand(req, res, next, req.startupDB.beforePost, req.startupDB.afterPost)
        }
        req.body = tools.ensureArray(req.body)

        if (req.method == 'POST') return await processMethod(req, res, next, collection, query, req.startupDB.beforePost, dbCreateObjects, req.startupDB.afterPost)
        if (req.method == 'PUT') return await processMethod(req, res, next, collection, query, req.startupDB.beforePut, dbUpdateObjects, req.startupDB.afterPut)
        if (req.method == 'DELETE') return await processMethod(req, res, next, collection, query, req.startupDB.beforeDelete, dbDeleteObjects, req.startupDB.afterDelete)
        if (req.method == 'PATCH') return await processMethod(req, res, next, collection, query, req.startupDB.beforePatch, dbPatchObjects, req.startupDB.afterPatch)

        next()
    }
}

// Register one or more hooks
// Expect a string or an array of strings with the names of the hooks and a function to register
const registerHook = function (hooks: Array<string>, fn: Function) {
    if (typeof fn != 'function') throw 'Registered hook is not a function'
    return async function (req: Req, res: Res, next: NextFunction) {
        if (!req.startupDB) req.startupDB = setupStartupDB()
        req.startupDB.params = Object.assign(req.startupDB.params || {}, req.params)

        for (const hook of hooks) {
            if (!req.startupDB[hook]) req.startupDB[hook] = []
            req.startupDB[hook].push(fn)
        }
        next()
    }
}

module.exports = {
    db,
    beforeGet: (fn: Function) => registerHook(['beforeGet'], fn),
    beforePost: (fn: Function) => registerHook(['beforePost'], fn),
    beforePatch: (fn: Function) => registerHook(['beforePatch'], fn),
    beforePut: (fn: Function) => registerHook(['beforePut'], fn),
    beforeDelete: (fn: Function) => registerHook(['beforeDelete'], fn),
    beforeAll: (fn: Function) => registerHook(['beforeGet', 'beforePost', 'beforePatch', 'beforePut', 'beforeDelete'], fn),
    afterGet: (fn: Function) => registerHook(['afterGet'], fn),
    afterPost: (fn: Function) => registerHook(['afterPost'], fn),
    afterPatch: (fn: Function) => registerHook(['afterPatch'], fn),
    afterPut: (fn: Function) => registerHook(['afterPut'], fn),
    afterDelete: (fn: Function) => registerHook(['afterDelete'], fn),
    afterAll: (fn: Function) => registerHook(['afterGet', 'afterPost', 'afterPatch', 'afterPut', 'afterDelete'], fn),
}
