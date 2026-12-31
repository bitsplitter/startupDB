import { Mutex, MutexInterface } from 'async-mutex'
import { Req, DBConfig, FlushCommandParams, CreateCommandParams, DropCommandParams, PurgeCommandParams, SimpleCommandParams } from './types'
import persist from './persistence'
import tools from './tools'
import path from 'path'
import debug from 'debug'
const debugLogger = debug('startupdb')

/**
 * Move all files in an oplog folder that are obsolete to it's accompanying archive folder
 */
const moveOpLog = async function (collection: string, oldCheckPoint: number, newCheckPoint: number, db: DBConfig) {
    for (let operation = oldCheckPoint; operation <= newCheckPoint; operation++) {
        await persist.archive(`oplog/${collection}/${operation}.json`, db)
    }
}
/**
 * Remove all files in an oplog folder that are obsolete
 */
const clearOplog = async function (collection: string, oldCheckPoint: number, newCheckPoint: number, db: DBConfig) {
    for (let operation = oldCheckPoint; operation <= newCheckPoint; operation++) {
        await persist.remove(`oplog/${collection}/${operation}.json`, db)
    }
}
// A checkpoint must never be written from an entry without data: loading it would fail on every request.
const hasCheckpointData = function (entry: any, isDataLoaded: (entry: any) => boolean) {
    if (!isDataLoaded(entry)) return false
    if (entry.options?.storageType == 'array') return Array.isArray(entry.data)
    return typeof entry.data == 'object' && entry.data !== null
}
const flush = async function (req: Req, commandParameters: FlushCommandParams, { startupDB, initStartupDB, isDataLoaded, manifestOf, toManifestOnlyEntry, checkpointBirthtime }) {
    const collection = commandParameters.collection
    const archive = commandParameters.options?.archive
    if (!collection) return { statusCode: 400, message: { error: 'No collection specified', errorId: 'tp5ut557FOBN' } }
    if (req.startupDB.options.opLogArchive != undefined && archive !== true && archive !== false)
        return { statusCode: 400, message: { error: 'No archive option specified', errorId: 'pL40dIKj81aW' } }

    const force = commandParameters.options?.force
    const oplogFiles = await persist.readdir('./oplog/' + collection, req.startupDB)
    if (oplogFiles.length == 0 && !force) return { response: 'OK' }
    const dataFiles = req.startupDB.dataFiles
    const collectionId = dataFiles + '/' + collection
    // An array collection that is only in memory for this flush is released again afterwards
    const wasLoaded = isDataLoaded(startupDB[collectionId])

    // Loading releases the lock, and while we wait to take it again another flush or a write may release the data of an
    // array collection (a manifest-only entry). Serializing that entry would write a checkpoint without data, so check
    // again under the lock and reload when needed.
    let release: MutexInterface.Releaser | undefined
    for (let attempt = 0; attempt < 3 && !release; attempt++) {
        if (!hasCheckpointData(startupDB[collectionId], isDataLoaded)) await initStartupDB(req.startupDB, collection)
        let mutex: MutexInterface = startupDB[collectionId]?.lock
        if (!mutex?.acquire) {
            mutex = new Mutex()
            startupDB[collectionId].lock = mutex
        }
        const releaseLock = await mutex.acquire()
        if (hasCheckpointData(startupDB[collectionId], isDataLoaded)) {
            release = releaseLock
            break
        }
        releaseLock()
        // A concurrent flush may already have checkpointed everything
        if (!force && (await persist.readdir('./oplog/' + collection, req.startupDB)).length == 0) return { response: 'OK' }
    }
    if (!release) return { statusCode: 503, message: { error: 'Collection data was released while flushing, try again', errorId: 'Fx7bQ2nVwL4k' } }
    try {
        const oldCheckPoint = startupDB[collectionId].checkPoint
        const newCheckPoint = startupDB[collectionId].nextOpLogId - 1
        const checkpointDir = './checkpoint/' + collection
        const latestFile = checkpointDir + '/latest.json'
        const tmpFile = latestFile + '.tmp'

        // If memory says "never checkpointed" while numbered checkpoints exist on disk, this collection was
        // (re)loaded from a missing/incomplete latest checkpoint. Flushing now would overwrite the latest
        // checkpoint with (near) empty data and clear the oplog, so refuse.
        if (oldCheckPoint == 0) {
            const checkpointFiles = await persist.readdir(checkpointDir, req.startupDB)
            if (checkpointFiles.some((file: string) => /^\d+\.json$/.test(file)))
                return { statusCode: 500, message: { error: 'Refusing to overwrite checkpoint: no checkpoint in memory but numbered checkpoints exist on disk', errorId: 'kQ2vNxR8mEpz' } }
        }

        // Write the new checkpoint to a temporary file first so the latest checkpoint never ceases to exist.
        const savedAt = new Date()
        let bufferToPersist = ''
        try {
            bufferToPersist = JSON.stringify({ ...startupDB[collectionId], checkPoint: newCheckPoint, savedAt: savedAt, checkpointBirthtime: undefined })
        } catch (err) {
            debugLogger(err)
            return { statusCode: 500, message: { error: 'Cannot serialize checkpoint, object too large?', errorId: 'RKdCqPkPyr7p' } }
        }

        try {
            await persist.writeFile(checkpointDir, 'latest.json.tmp', bufferToPersist, req.startupDB)
        } catch (err) {
            debugLogger(err)
            return { statusCode: 500, message: { error: 'Cannot save checkpoint', errorId: 'Wms3x0goxHni' } }
        }

        // An array collection's manifest is written before the oplog files it accounts for are removed, so it never lags behind:
        // a lagging manifest would hand out opLogIds that are already part of the checkpoint.
        const isArray = startupDB[collectionId].options?.storageType == 'array'
        if (isArray) {
            try {
                await persist.writeManifest(collection, manifestOf(startupDB[collectionId], { checkPoint: newCheckPoint, savedAt: savedAt }), req.startupDB)
            } catch (err) {
                debugLogger(err)
                return { statusCode: 500, message: { error: 'Cannot save manifest', errorId: 'Mf7pR2kXq9Lb' } }
            }
        }

        // Preserve the current checkpoint under its number (copy, not rename), then atomically replace it.
        // On failure the old checkpoint is still intact and no in-memory state has changed.
        try {
            if (oldCheckPoint > 0 && persist.existsSync(latestFile, req.startupDB))
                await persist.copyFile(latestFile, checkpointDir + '/' + oldCheckPoint + '.json', req.startupDB)
            await persist.replaceFile(tmpFile, latestFile, req.startupDB)
        } catch (err) {
            debugLogger(err)
            return { statusCode: 500, message: { error: 'Unable to rename checkpoint', errorId: '2aH6sQe0Ojkc' } }
        }

        // Only commit in-memory state after the new checkpoint is durably in place.
        startupDB[collectionId].checkPoint = newCheckPoint
        startupDB[collectionId].savedAt = savedAt
        startupDB[collectionId].checkpointBirthtime = await checkpointBirthtime(req.startupDB, collection)
        if (req.startupDB.options.opLogArchive != undefined && archive == true) await moveOpLog(collection, oldCheckPoint, newCheckPoint, req.startupDB)
        else await clearOplog(collection, oldCheckPoint, newCheckPoint, req.startupDB)
        if (isArray && !wasLoaded) toManifestOnlyEntry(collectionId, startupDB[collectionId])
        return { response: 'OK' }
    } finally {
        release()
    }
}
const create = async function (req: Req, commandParameters: CreateCommandParams, { startupDB }) {
    const collection = commandParameters.collection
    if (!collection) return { statusCode: 400, message: { error: 'No collection specified', errorId: 'z3CZhGh6zoSR' } }
    const dataFiles = req.startupDB.dataFiles
    const collectionId = dataFiles + '/' + collection
    try {
        if (persist.existsSync('./checkpoint/' + collection + '/latest.json', req.startupDB))
            return { statusCode: 409, message: { error: 'Collection already exists', errorId: 'CuQn5ZSSIN79' } }
    } catch (err) {
        console.log(err)
    }
    startupDB[collectionId] = tools.deepCopy(tools.EMPTY_COLLECTION)
    startupDB[collectionId].lastAccessed = new Date().getTime()
    if (commandParameters.options) startupDB[collectionId].options = commandParameters.options
    if (commandParameters.options?.storageType == 'array') startupDB[collectionId].data = []
    await persist.writeFile('./checkpoint/' + collection, 'latest.json', JSON.stringify(startupDB[collectionId]), req.startupDB)
    await writeInitialManifest(req, collection, startupDB[collectionId])
    return { response: 'OK' }
}
// A new array collection gets its manifest right away, so its writes never need to load it
const writeInitialManifest = async function (req: Req, collection: string, entry: any) {
    if (entry?.options?.storageType != 'array') return
    await persist.writeManifest(collection, { checkPoint: 0, nextOpLogId: 1, savedAt: 0, lastModified: 0, options: entry.options }, req.startupDB)
}
/*
 * A read of a collection that does not exist leaves an empty object collection in memory. Nothing was ever written to it,
 * so it is not a collection yet: ensureCollection still has to create it, with the options it was asked for.
 */
const isPlaceholder = (entry: any): boolean =>
    entry.data === undefined || (entry.nextOpLogId == 1 && !entry.checkPoint && !Array.isArray(entry.data) && Object.keys(entry.data).length == 0)

const ensureCollection = async function (req: Req, commandParameters: CreateCommandParams, { startupDB }) {
    const collection = commandParameters.collection
    if (!collection) return { statusCode: 400, message: { error: 'No collection specified', errorId: 'z3CZhGh6zoSR' } }
    const dataFiles = req.startupDB.dataFiles
    const collectionId = dataFiles + '/' + collection
    // A load of the collection that is on its way holds this lock: wait for it, or it puts its placeholder over the new collection
    const lock = startupDB[collectionId]?.lock
    const release = lock?.acquire ? await lock.acquire() : undefined
    try {
        try {
            // A checkpoint on disk is the collection
            if (persist.existsSync('./checkpoint/' + collection + '/latest.json', req.startupDB)) return { response: 'OK' }
            if (startupDB[collectionId] !== undefined && !isPlaceholder(startupDB[collectionId])) return { response: 'OK' }
        } catch (err) {
            console.log(err)
        }
        const created = tools.deepCopy(tools.EMPTY_COLLECTION)
        if (commandParameters.options) created.options = commandParameters.options
        if (commandParameters.options?.storageType == 'array') (<any>created).data = []
        await persist.writeFile('./checkpoint/' + collection, 'latest.json', JSON.stringify(created), req.startupDB)
        await writeInitialManifest(req, collection, created)
        // Readers and writers that wait for the lock must find it on the new entry, and load the collection from disk
        if (release) created.lock = lock
        startupDB[collectionId] = created
        return { response: 'OK' }
    } finally {
        if (release) release()
    }
}
const drop = async function (req: Req, commandParameters: DropCommandParams, { startupDB, faultyCollections }) {
    const collection = commandParameters.collection
    if (!collection) return { statusCode: 400, message: { error: 'No collection specified', errorId: '3CzZhhG6zuQ8' } }
    const dataFiles = req.startupDB.dataFiles
    const collectionId = dataFiles + '/' + collection
    if (!persist.rmdirSync('./oplog/' + collection, req.startupDB)) return { statusCode: 500, message: { error: 'Cannot remove files from oplog', errorId: 'QWmnJ8sUdhzw' } }
    if (!persist.rmdirSync('./checkpoint/' + collection, req.startupDB))
        return { statusCode: 500, message: { error: 'Cannot remove files from checkpoint', errorId: 'Zmn8smIUdhzw' } }

    delete startupDB[collectionId]
    delete faultyCollections[collectionId]
    return { response: 'OK' }
}
/*
 * The manifest of an array collection may count operations that were never flushed. Purging them would leave it ahead of the
 * checkpoint, so the next write would leave a gap in the oplog. The manifest goes before the oplog files do: a crash in between
 * leaves no manifest, and the next write then loads the collection and writes a new one.
 */
const cannotRemoveManifest = { statusCode: 500, message: { error: 'Cannot remove manifest', errorId: 'Pg3wM8nQxT5v' } }
const purgeOplog = async function (req: Req, commandParameters: PurgeCommandParams, { startupDB, initStartupDB, faultyCollections, manifestOf }) {
    const collections = commandParameters.collection
    if (!collections) return { statusCode: 400, message: { error: 'No collection specified', errorId: 'CIvNZ51YQM6q' } }
    if (collections == '*') {
        try {
            await persist.removeAllManifests(req.startupDB)
        } catch (err) {
            debugLogger(err)
            return cannotRemoveManifest
        }
        if (!persist.rmdirSync('./oplog', req.startupDB)) return { statusCode: 500, message: { error: 'Cannot remove files from oplog', errorId: 'WLmnUdhzwJ8s' } }
        for (const collectionId in startupDB) startupDB[collectionId] = {}
        for (const collectionId in faultyCollections) delete faultyCollections[collectionId]
        return { response: 'OK' }
    }
    const dataFiles = req.startupDB.dataFiles
    for (const collection of collections.split(',')) {
        const collectionId = dataFiles + '/' + collection
        try {
            await persist.removeManifest(collection, req.startupDB)
        } catch (err) {
            debugLogger(err)
            return cannotRemoveManifest
        }
        if (!persist.rmdirSync('./oplog/' + collection, req.startupDB)) return { statusCode: 500, message: { error: 'Cannot remove files from oplog', errorId: 'J8nUdhzWLmws' } }
        startupDB[collectionId] = {}
        delete faultyCollections[collectionId]
        await initStartupDB(req.startupDB, collection)
        // Reloaded from the checkpoint alone: a manifest written now is exact. If writing it fails, the next write loads and retries.
        const entry = startupDB[collectionId]
        if (entry?.options?.storageType == 'array' && entry.finishedLoading) {
            try {
                await persist.writeManifest(collection, manifestOf(entry), req.startupDB)
            } catch (err) {
                debugLogger(err)
            }
        }
    }
    return { response: 'OK' }
}
const clearCache = async function (req: Req, commandParameters: PurgeCommandParams, { startupDB, faultyCollections }) {
    const collections = commandParameters.collection
    if (!collections) return { statusCode: 400, message: { error: 'No collection specified', errorId: 'CIvNZ51YQM6q' } }
    if (collections == '*') {
        for (const collectionId in startupDB) startupDB[collectionId] = {}
        for (const collectionId in faultyCollections) delete faultyCollections[collectionId]
        return { response: 'OK' }
    }
    const dataFiles = req.startupDB.dataFiles
    for (const collection of collections.split(',')) {
        const collectionId = dataFiles + '/' + collection
        // An empty entry has no finishedLoading, so the next read reloads from disk.
        // Deleting the key would also drop it from the cache count the garbage collector reports.
        startupDB[collectionId] = {}
        delete faultyCollections[collectionId]
    }
    return { response: 'OK' }
}
/**
 * Cheap oplog check: only the file names are inspected. The <n>.json files must form an unbroken increasing sequence.
 * Neither the checkpoint nor the file contents are read, so a missing first file or a corrupt file is not detected here
 * (loading the collection does detect those). For the same reason a healthy chain does not clear an existing fault.
 */
const opLogHealthCheck = async function (req: Req, commandParameters: PurgeCommandParams, { faultyCollections, latchOplogFault }) {
    const db = req.startupDB
    const dataFiles = db.dataFiles
    const target = commandParameters.collection
    const oplogRoot = path.join(dataFiles, 'oplog')
    const collections =
        !target || target == '*'
            ? persist
                  .readdirRecursive(oplogRoot)
                  .map((dir: string) => path.relative(oplogRoot, dir).replace(/\\/g, '/'))
                  .filter((collection: string) => collection != '')
            : target.split(',')
    const errors: Array<object> = []
    for (const collection of collections) {
        try {
            const opLogIds = (await persist.readdir('./oplog/' + collection, db))
                .filter(persist.isOplogFileName)
                .map((fileName: string) => parseInt(fileName))
                .sort((a: number, b: number) => a - b)
            for (let i = 1; i < opLogIds.length; i++) {
                const expectedId = opLogIds[i - 1] + 1
                if (opLogIds[i] != expectedId) {
                    latchOplogFault(db, collection, expectedId, `missing oplog file ${expectedId}.json (next file is ${opLogIds[i]}.json)`)
                    break
                }
            }
        } catch (err) {
            errors.push({ collection, error: err?.message })
        }
    }
    const faulty = Object.keys(faultyCollections)
        .filter((collectionId) => collectionId.startsWith(dataFiles + '/'))
        .map((collectionId) => faultyCollections[collectionId].body)
    return { status: 'success', checked: collections.length, faultyCollections: faulty, errors }
}
const garbageCollector = async function (req: Req, commandParameters: SimpleCommandParams, { startupDBGC }) {
    const deletedCollections = startupDBGC()
    return { status: 'success', deletedCollections: deletedCollections }
}
const inspect = async function (
    req: Req,
    commandParameters: SimpleCommandParams,
    { startupDB, MAX_BYTES_IN_MEMORY, usedBytesInMemory }: { startupDB: any; MAX_BYTES_IN_MEMORY: number; usedBytesInMemory: number }
) {
    const v8 = require('v8')
    const heap = v8.getHeapStatistics()
    const orderedCollections = Object.keys(startupDB)
        .map((collection) => ({ collection: collection, lastAccessed: startupDB[collection].lastAccessed }))
        .sort((a, b) => a.lastAccessed - b.lastAccessed)

    return {
        status: 'success',
        usedBytesInMemory: usedBytesInMemory,
        MAX_BYTES_IN_MEMORY: MAX_BYTES_IN_MEMORY,
        total_heap_size: heap.total_heap_size,
        heap_size_limit: heap.heap_size_limit,
        heap_used: ((heap.total_heap_size / heap.heap_size_limit) * 100).toFixed(2) + '%',
        leastRecentlyUsed: {
            collection: orderedCollections[0]?.collection,
            lastAccessed: orderedCollections[0]?.lastAccessed,
        },
        nrCollectionsInCache: orderedCollections.length,
    }
}
const list = async function (req: Req, commandParameters: SimpleCommandParams, { startupDB, faultyCollections }) {
    const dataFiles = req.startupDB.dataFiles
    const collectionsList: Array<{
        name: string
        inCache: boolean
        dataLoaded?: boolean
        count: number
        checkPoint: number
        lastOplogId: number
        faulty?: boolean
        faultError?: string
    }> = Object.keys(startupDB).map((collectionName) => {
        return {
            name: collectionName,
            inCache: true,
            // false for an array collection that is only known from its manifest
            dataLoaded: Boolean(startupDB[collectionName].data) && !startupDB[collectionName].manifestOnly,
            count: startupDB[collectionName].data ? Object.keys(startupDB[collectionName].data)?.length : 0,
            checkPoint: startupDB[collectionName].checkPoint,
            lastOplogId: startupDB[collectionName].lastOplogId || 0,
        }
    })
    function addCollections(names: Array<string>) {
        const listedCollectionIndex = {}
        collectionsList.forEach((collection) => {
            listedCollectionIndex[collection.name] = true
        })
        const list = names.filter((name) => !listedCollectionIndex[name])
        list.forEach((name) => {
            collectionsList.push({ name, inCache: false, count: 0, checkPoint: 0, lastOplogId: 0 })
        })
    }
    function addCollectionsFromFolder(folder) {
        addCollections(persist.readdirRecursive(dataFiles + '/' + folder).map((dir: string) => dir.replace('/' + folder, '').replace('\\' + folder, '')))
    }
    addCollectionsFromFolder('oplog')
    addCollectionsFromFolder('checkpoint')
    addCollections(Object.keys(faultyCollections))
    collectionsList.forEach((c) => (c.name = c.name.replace(dataFiles + '/', '')))
    collectionsList.forEach((c) => (c.name = c.name.replace(dataFiles + '\\', '')))
    collectionsList.forEach((c) => (c.name = c.name.replace(/\\/g, '/')))
    collectionsList.forEach((c) => {
        const fault = faultyCollections[dataFiles + '/' + c.name]
        c.faulty = Boolean(fault)
        if (fault) c.faultError = fault.body?.error || fault.message
    })

    return { collections: collectionsList }
}
export default {
    create,
    drop,
    ensureCollection,
    flush,
    garbageCollector,
    inspect,
    list,
    purgeOplog,
    clearCache,
    opLogHealthCheck,
}
