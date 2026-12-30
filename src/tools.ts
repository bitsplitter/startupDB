import { MutexInterface } from 'async-mutex'

function deepCopy<Type>(obj: Type): Type {
    return <Type>JSON.parse(JSON.stringify(obj))
}
const EMPTY_COLLECTION = {
    checkPoint: 0,
    nextOpLogId: 1,
    savedAt: 0,
    lock: <MutexInterface>{},
    data: {},
    options: {},
    lastAccessed: 0,
    lastModified: 0,
    length: 0,
    loading: false,
    finishedLoading: false,
}
/*
 * Ensure that an object is an array. If so, return object, else return a one-element array with the object
 */
function ensureArray(object: any): Array<any> {
    if (!Array.isArray(object)) return [object]
    return object
}

/*
 * Collection names become directory names under dataFiles, so they must not be able to escape it
 */
function isValidCollectionName(collection: any): boolean {
    if (typeof collection != 'string' || collection.length == 0) return false
    if (collection.includes('\0') || collection.includes('\\')) return false
    return collection.split('/').every((segment) => segment != '' && segment != '..')
}

/*
 * Where a write stands that was computed from the collection as it was at fromOpLogId:
 * - 'current': nothing was written since, the write can be applied.
 * - 'behind': others wrote since, and the oplog still holds what they wrote.
 * - 'tooOld': a flush removed those entries, or the id was never given out: the sender has to load the collection again.
 */
function orderOf(fromOpLogId: number, checkPoint: number, nextOpLogId: number): 'current' | 'behind' | 'tooOld' {
    if (fromOpLogId == nextOpLogId - 1) return 'current'
    if (fromOpLogId >= checkPoint && fromOpLogId < nextOpLogId) return 'behind'
    return 'tooOld'
}

export default {
    deepCopy,
    orderOf,
    EMPTY_COLLECTION,
    ensureArray,
    isValidCollectionName,
}
