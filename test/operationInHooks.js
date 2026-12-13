/*
After a write, hooks get the oplog entry it made:
- an after-hook finds it as response.operation (opLogId, timestamp, data, and oldData for update, patch and delete);
- an in-process write (req.startupDB.createObjects and friends) returns it the same way.
The entry is for hooks only, it is never sent to the client.

req.startupDB.readOplog(collection) returns the complete entries since the checkpoint, in order. Unlike the HTTP
read (?fromOpLogId=) it keeps oldData for update and patch entries.
*/
const request = require('supertest')
const assert = require('assert')
const express = require('express')
const fs = require('fs')
const path = require('path')
const startupDB = require('../dist/server.js')

const root = path.join(__dirname, '..', 'tmp')
fs.mkdirSync(root, { recursive: true })
const dataDir = fs.mkdtempSync(path.join(root, 'operationInHooks-'))

// What the after-hooks saw, newest last
const seen = []
const remember = async (req, response) => {
    seen.push(response.operation)
    return response
}
const app = express()
app.use(express.json())
// GET /db/readOplog?collection=<name> returns req.startupDB.readOplog(<name>)
app.use(
    '/db/readOplog',
    startupDB.beforeGet(async (req) => ({ statusCode: 200, data: await req.startupDB.readOplog(req.query.collection) }))
)
// POST /db/inProcess/<name> creates the body in <name> through req.startupDB.createObjects and returns what that call returned
app.use(
    '/db/inProcess/:collection',
    startupDB.beforePost(async (req) => ({ statusCode: 200, data: await req.startupDB.createObjects(req.startupDB.params.collection, req.body) }))
)
app.use('/db', startupDB.afterPost(remember), startupDB.afterPut(remember), startupDB.afterPatch(remember), startupDB.afterDelete(remember))
app.use('/db', startupDB.db({ dataFiles: dataDir }))
const server = app.listen(0, '127.0.0.1')

const J = { 'Content-Type': 'application/json' }
const post = (collection, body) => request(server).post(`/db/${collection}`).set(J).send(body)
const put = (collection, body) => request(server).put(`/db/${collection}`).set(J).send(body)
const patch = (collection, body) => request(server).patch(`/db/${collection}`).set(J).send(body)
const dbaCommand = (body) => request(server).post('/db').set(J).send(body)
const readOplog = async (collection) => (await request(server).get(`/db/readOplog?collection=${collection}`).expect(200)).body
const lastSeen = () => seen[seen.length - 1]

let n = 0
const fresh = () => `operation${++n}`

after(function (done) {
    server.close(() => {
        fs.rmSync(dataDir, { recursive: true, force: true })
        done()
    })
})

describe('response.operation in after-hooks', function () {
    it('holds the oplog entry of a create, and is not sent to the client', async function () {
        const c = fresh()
        const before = Date.now()
        const res = await post(c, [{ id: 'a', qty: 1 }]).expect(200)
        assert.deepStrictEqual(res.body, [{ id: 'a', qty: 1 }])
        const operation = lastSeen()
        assert.strictEqual(operation.operation, 'create')
        assert.strictEqual(operation.collection, c)
        assert.strictEqual(operation.opLogId, 1)
        assert.deepStrictEqual(operation.data, [{ id: 'a', qty: 1 }])
        assert.ok(operation.timestamp.unixTimeStamp >= before)
    })

    it('holds the old and the new documents of an update', async function () {
        const c = fresh()
        await post(c, [{ id: 'a', qty: 1 }]).expect(200)
        await put(c, [{ id: 'a', qty: 2 }]).expect(200)
        const operation = lastSeen()
        assert.strictEqual(operation.operation, 'update')
        assert.strictEqual(operation.opLogId, 2)
        assert.deepStrictEqual(operation.oldData, [{ id: 'a', qty: 1 }])
        assert.deepStrictEqual(operation.data, [{ id: 'a', qty: 2 }])
    })

    it('holds the old documents and the patches of a patch', async function () {
        const c = fresh()
        await post(c, [{ id: 'a', qty: 1 }]).expect(200)
        const patches = [{ id: 'a', patch: [{ op: 'replace', path: '/qty', value: 3 }] }]
        await patch(c, patches).expect(200)
        const operation = lastSeen()
        assert.strictEqual(operation.operation, 'patch')
        assert.deepStrictEqual(operation.oldData, [{ id: 'a', qty: 1 }])
        assert.deepStrictEqual(operation.data, patches)
    })

    it('holds the deleted documents of a delete', async function () {
        const c = fresh()
        await post(c, [{ id: 'a', qty: 1 }]).expect(200)
        await request(server).delete(`/db/${c}?id=a`).expect(200)
        const operation = lastSeen()
        assert.strictEqual(operation.operation, 'delete')
        assert.strictEqual(operation.opLogId, 2)
        assert.deepStrictEqual(operation.oldData, [{ id: 'a', qty: 1 }])
    })

    it('is absent when nothing was written', async function () {
        const c = fresh()
        await post(c, [{ id: 'a' }]).expect(200)
        await post(c, [{ id: 'a' }]).expect(409)
        assert.strictEqual(lastSeen(), undefined)
        await request(server).delete(`/db/${c}?id=unknown`).expect(200)
        assert.strictEqual(lastSeen(), undefined)
    })

    it('is returned by an in-process write as well', async function () {
        const c = fresh()
        const result = (await post(`inProcess/${c}`, [{ id: 'a' }]).expect(200)).body
        assert.strictEqual(result.statusCode, 200)
        assert.strictEqual(result.operation.operation, 'create')
        assert.strictEqual(result.operation.collection, c)
        assert.strictEqual(result.operation.opLogId, 1)
    })
})

describe('readOplog', function () {
    it('returns nothing for a collection that does not exist', async function () {
        assert.deepStrictEqual(await readOplog(fresh()), [])
    })

    it('returns the complete entries in order, with oldData where the HTTP read leaves it out', async function () {
        const c = fresh()
        await post(c, [{ id: 'a', qty: 1 }]).expect(200)
        await put(c, [{ id: 'a', qty: 2 }]).expect(200)
        await patch(c, [{ id: 'a', patch: [{ op: 'replace', path: '/qty', value: 3 }] }]).expect(200)
        await request(server).delete(`/db/${c}?id=a`).expect(200)
        const entries = await readOplog(c)
        assert.deepStrictEqual(
            entries.map((e) => [e.opLogId, e.operation]),
            [
                [1, 'create'],
                [2, 'update'],
                [3, 'patch'],
                [4, 'delete'],
            ]
        )
        assert.deepStrictEqual(entries[1].oldData, [{ id: 'a', qty: 1 }])
        assert.deepStrictEqual(entries[2].oldData, [{ id: 'a', qty: 2 }])
        assert.deepStrictEqual(entries[3].oldData, [{ id: 'a', qty: 3 }])
        assert.ok(entries.every((e) => e.timestamp.unixTimeStamp > 0))
        const http = (await request(server).get(`/db/${c}?fromOpLogId=0`).expect(200)).body
        assert.strictEqual(http[1].oldData, undefined)
        assert.strictEqual(http[2].oldData, undefined)
    })

    it('starts after the checkpoint: empty after a flush, then only what was written since', async function () {
        const c = fresh()
        await post(c, [{ id: 'a' }]).expect(200)
        await post(c, [{ id: 'b' }]).expect(200)
        await dbaCommand({ command: 'flush', collection: c }).expect(200)
        assert.deepStrictEqual(await readOplog(c), [])
        await post(c, [{ id: 'c' }]).expect(200)
        const entries = await readOplog(c)
        assert.deepStrictEqual(
            entries.map((e) => [e.opLogId, e.data[0].id]),
            [[3, 'c']]
        )
    })

    it('reads from disk after clearCache', async function () {
        const c = fresh()
        await post(c, [{ id: 'a' }]).expect(200)
        await put(c, [{ id: 'a', qty: 2 }]).expect(200)
        await dbaCommand({ command: 'clearCache', collection: c }).expect(200)
        const entries = await readOplog(c)
        assert.deepStrictEqual(
            entries.map((e) => e.opLogId),
            [1, 2]
        )
        assert.deepStrictEqual(entries[1].oldData, [{ id: 'a' }])
    })

    it('reads an array collection without loading its data', async function () {
        const c = fresh()
        await dbaCommand({ command: 'create', collection: c, options: { storageType: 'array' } }).expect(200)
        await post(c, [{ id: 'a' }]).expect(200)
        await dbaCommand({ command: 'flush', collection: c }).expect(200)
        await post(c, [{ id: 'b' }]).expect(200)
        await dbaCommand({ command: 'clearCache', collection: c }).expect(200)
        const entries = await readOplog(c)
        assert.deepStrictEqual(
            entries.map((e) => e.data[0].id),
            ['b']
        )
        const listed = (await request(server).get('/db').expect(200)).body.collections.find((x) => x.name == c)
        assert.notStrictEqual(listed?.dataLoaded, true)
    })

    it('returns nothing for an invalid collection name', async function () {
        assert.deepStrictEqual(await readOplog('..%2Fescape'), [])
    })
})
