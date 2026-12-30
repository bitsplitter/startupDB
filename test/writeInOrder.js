/*
A write that carries ?fromOpLogId= says: this was computed from the collection as it was at that oplog id.
It is applied only when nothing was written since. Otherwise nothing is written and the sender is told what to do:
- 409 with the entries it missed (opLog), when the oplog still holds them;
- 404 when a flush removed them: load the collection again.
A write without fromOpLogId is applied as it comes.
*/
const request = require('supertest')
const assert = require('assert')
const express = require('express')
const fs = require('fs')
const path = require('path')
const startupDB = require('../dist/server.js')
const tools = require('../dist/tools.js').default

const root = path.join(__dirname, '..', 'tmp')
fs.mkdirSync(root, { recursive: true })
const dataDir = fs.mkdtempSync(path.join(root, 'writeInOrder-'))

const app = express()
app.use(express.json())
app.use('/db', startupDB.db({ dataFiles: dataDir }))
const server = app.listen(0, '127.0.0.1')

const J = { 'Content-Type': 'application/json' }
const post = (collection, body) => request(server).post(`/db/${collection}`).set(J).send(body)
const put = (collection, body) => request(server).put(`/db/${collection}`).set(J).send(body)
const patch = (collection, body) => request(server).patch(`/db/${collection}`).set(J).send(body)
const del = (collection) => request(server).delete(`/db/${collection}`)
const dbaCommand = (body) => request(server).post('/db').set(J).send(body)
const documents = async (collection) => (await request(server).get(`/db/${collection}`).expect(200)).body
const lastOpLogId = async (collection) => parseInt((await request(server).get(`/db/${collection}`).expect(200)).headers['x-last-oplog-id'])

let n = 0
const fresh = () => `order${++n}`
const COLUMNS = ['barcode', 'size']
// A collection with one document, at oplog id 1
const withColumns = async () => {
    const c = fresh()
    await post(c, [{ id: 'a', columns: COLUMNS }]).expect(200)
    return c
}
const addBrand = [{ id: 'a', patch: [{ op: 'add', path: '/columns/2', value: 'brand' }] }]

after(function (done) {
    server.close(() => {
        fs.rmSync(dataDir, { recursive: true, force: true })
        done()
    })
})

describe('orderOf', function () {
    it('is current when nothing was written since', function () {
        assert.strictEqual(tools.orderOf(0, 0, 1), 'current')
        assert.strictEqual(tools.orderOf(7, 5, 8), 'current')
        assert.strictEqual(tools.orderOf(5, 5, 6), 'current')
    })
    it('is behind when the oplog still holds what was written since', function () {
        assert.strictEqual(tools.orderOf(0, 0, 3), 'behind')
        assert.strictEqual(tools.orderOf(5, 5, 8), 'behind')
    })
    it('is too old before the checkpoint, and for an id that was never given out', function () {
        assert.strictEqual(tools.orderOf(4, 5, 8), 'tooOld')
        assert.strictEqual(tools.orderOf(9, 5, 8), 'tooOld')
        assert.strictEqual(tools.orderOf(NaN, 0, 1), 'tooOld')
    })
})

describe('a write with fromOpLogId', function () {
    it('is applied when nothing was written since, and answers with its own entry', async function () {
        const c = await withColumns()
        const res = await patch(`${c}?fromOpLogId=1`, addBrand).expect(200)
        assert.deepStrictEqual(
            res.body.map((e) => [e.opLogId, e.operation]),
            [[2, 'patch']]
        )
        assert.deepStrictEqual((await documents(c))[0].columns, ['barcode', 'size', 'brand'])
    })

    it('is refused with what was written since, for every method', async function () {
        const writes = [
            (c) => post(`${c}?fromOpLogId=1`, [{ id: 'b' }]),
            (c) => put(`${c}?fromOpLogId=1`, [{ id: 'a', columns: [] }]),
            (c) => patch(`${c}?fromOpLogId=1`, addBrand),
            (c) => del(`${c}?fromOpLogId=1&id=a`),
            (c) => del(`${c}?fromOpLogId=1&filter=id=="a"`),
        ]
        for (const write of writes) {
            const c = await withColumns()
            await patch(c, addBrand).expect(200) // someone else, oplog id 2
            const res = await write(c).expect(409)
            assert.strictEqual(res.body.errorId, 'q3ZrT8wLm1Xc')
            assert.deepStrictEqual(
                res.body.opLog.map((e) => [e.opLogId, e.operation, e.oldData]),
                [[2, 'patch', undefined]]
            )
            assert.deepStrictEqual(await documents(c), [{ id: 'a', columns: ['barcode', 'size', 'brand'] }])
            assert.strictEqual(await lastOpLogId(c), 2)
        }
    })

    it('does not repeat array entries when two senders add the same ones', async function () {
        const c = await withColumns()
        await patch(`${c}?fromOpLogId=1`, addBrand).expect(200)
        await patch(`${c}?fromOpLogId=1`, addBrand).expect(409)
        assert.deepStrictEqual((await documents(c))[0].columns, ['barcode', 'size', 'brand'])
    })

    it('does not bring back a deleted document', async function () {
        const c = await withColumns()
        await del(`${c}?id=a`).expect(200)
        const res = await patch(`${c}?fromOpLogId=1`, [{ id: 'a', nickname: 'late' }]).expect(409)
        assert.strictEqual(res.body.opLog[0].operation, 'delete')
        assert.deepStrictEqual(await documents(c), [])
    })

    it('is refused before anything else is looked at', async function () {
        const c = await withColumns()
        await post(c, [{ id: 'b' }]).expect(200)
        // Without fromOpLogId this is "id already exists", which has no opLog to recover with
        const res = await post(`${c}?fromOpLogId=1`, [{ id: 'b' }]).expect(409)
        assert.strictEqual(res.body.errorId, 'q3ZrT8wLm1Xc')
        await del(`${c}?fromOpLogId=1&id=unknown`).expect(409)
    })

    it('lets only one of two writes based on the same state through', async function () {
        const c = await withColumns()
        const answers = await Promise.all([
            patch(`${c}?fromOpLogId=1`, addBrand),
            patch(`${c}?fromOpLogId=1`, addBrand),
            put(`${c}?fromOpLogId=1`, [{ id: 'b' }]),
            post(`${c}?fromOpLogId=1`, [{ id: 'c' }]),
        ])
        assert.deepStrictEqual(answers.map((res) => res.status).sort(), [200, 409, 409, 409])
        assert.strictEqual(await lastOpLogId(c), 2)
        const stored = await documents(c)
        assert.ok(stored.length <= 2)
        assert.ok(stored[0].columns.length <= 3)
    })

    it('is refused with 404, and not applied, when a flush removed what was written since', async function () {
        const c = await withColumns()
        await patch(c, addBrand).expect(200)
        await dbaCommand({ command: 'flush', collection: c }).expect(200)
        const res = await patch(`${c}?fromOpLogId=1`, addBrand).expect(404)
        assert.strictEqual(res.body.errorId, 'Hn5cV2yKp9Ad')
        assert.deepStrictEqual((await documents(c))[0].columns, ['barcode', 'size', 'brand'])
        assert.strictEqual(await lastOpLogId(c), 2)
        // The sender loads again and is at oplog id 2
        await patch(`${c}?fromOpLogId=2`, [{ id: 'a', theme: 'dark' }]).expect(200)
    })

    it('is refused with 404 when the id was never given out', async function () {
        const c = await withColumns()
        await put(`${c}?fromOpLogId=5`, [{ id: 'a', columns: [] }]).expect(404)
        assert.deepStrictEqual((await documents(c))[0].columns, COLUMNS)
    })

    it('is refused with 400, and not applied, when fromOpLogId is not a number', async function () {
        const c = await withColumns()
        await put(`${c}?fromOpLogId=aap`, [{ id: 'a', columns: [] }]).expect(400)
        assert.deepStrictEqual((await documents(c))[0].columns, COLUMNS)
    })

    it('holds for an array collection', async function () {
        const c = fresh()
        await dbaCommand({ command: 'create', collection: c, options: { storageType: 'array' } }).expect(200)
        await post(`${c}?fromOpLogId=0`, [{ sale: 1 }]).expect(200)
        const res = await post(`${c}?fromOpLogId=0`, [{ sale: 2 }]).expect(409)
        assert.deepStrictEqual(res.body.opLog[0].data, [{ sale: 1 }])
        await post(`${c}?fromOpLogId=1`, [{ sale: 2 }]).expect(200)
        assert.deepStrictEqual(await documents(c), [{ sale: 1 }, { sale: 2 }])
    })
})

describe('a write without fromOpLogId', function () {
    it('is applied whatever was written before', async function () {
        const c = await withColumns()
        await patch(c, addBrand).expect(200)
        await put(c, [{ id: 'a', columns: [] }]).expect(200)
        await post(c, [{ id: 'b' }]).expect(200)
        await del(`${c}?id=b`).expect(200)
        assert.deepStrictEqual(await documents(c), [{ id: 'a', columns: [] }])
    })
})
