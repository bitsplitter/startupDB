/*
req.startupDB.headObjects(collection) is the in-process HEAD, like getObjects is the in-process GET.
It returns the same headers as HTTP HEAD, read from the checkpoint and oplog files, and never loads the collection.
*/
const request = require('supertest')
const assert = require('assert')
const express = require('express')
const fs = require('fs')
const path = require('path')
const startupDB = require('../dist/server.js')

const root = path.join(__dirname, '..', 'tmp')
fs.mkdirSync(root, { recursive: true })
const dataDir = fs.mkdtempSync(path.join(root, 'headObjects-'))

const app = express()
app.use(express.json())
// GET /db/head?collection=<name> returns the result of req.startupDB.headObjects(<name>)
app.use(
    '/db/head',
    startupDB.beforeGet(async (req) => ({ statusCode: 200, data: await req.startupDB.headObjects(req.query.collection) }))
)
app.use('/db', startupDB.db({ dataFiles: dataDir }))
const server = app.listen(0, '127.0.0.1')

const J = { 'Content-Type': 'application/json' }
const post = (collection, body) => request(server).post(`/db/${collection}`).set(J).send(body)
const dbaCommand = (body) => request(server).post('/db').set(J).send(body)
const inProcessHead = async (collection) => (await request(server).get(`/db/head?collection=${collection}`).expect(200)).body
const httpHead = async (collection) => (await request(server).head(`/db/${collection}`).expect(200)).headers
const listed = async (collection) => (await request(server).get('/db').expect(200)).body.collections.find((c) => c.name == collection)

let n = 0
const fresh = () => `head${++n}`

after(function (done) {
    server.close(() => {
        fs.rmSync(dataDir, { recursive: true, force: true })
        done()
    })
})

describe('headObjects', function () {
    it('reports oplog id -1 and checkpoint time 0 for a collection that does not exist', async function () {
        const result = await inProcessHead(fresh())
        assert.strictEqual(result.statusCode, 200)
        assert.strictEqual(result.headers['x-last-oplog-id'], -1)
        assert.strictEqual(result.headers['x-last-checkpoint-time'], 0)
        assert.strictEqual(result.headers['Content-Type'], 'application/json')
    })

    it('reports the oplog id and no checkpoint after a create, before any flush', async function () {
        const c = fresh()
        await post(c, [{ id: 'a' }]).expect(200)
        const { headers } = await inProcessHead(c)
        assert.ok(headers['x-last-oplog-id'] > -1)
        assert.strictEqual(headers['x-last-checkpoint-time'], 0)
    })

    it('reports a checkpoint time after a flush', async function () {
        const c = fresh()
        await post(c, [{ id: 'a' }]).expect(200)
        await dbaCommand({ command: 'flush', collection: c }).expect(200)
        const { headers } = await inProcessHead(c)
        assert.ok(headers['x-last-checkpoint-time'] > 0)
    })

    it('reads from disk after clearCache and does not load the collection', async function () {
        const c = fresh()
        await post(c, [{ id: 'a' }]).expect(200)
        await dbaCommand({ command: 'flush', collection: c }).expect(200)
        await post(c, [{ id: 'b' }]).expect(200)
        const before = (await inProcessHead(c)).headers
        await dbaCommand({ command: 'clearCache', collection: c }).expect(200)
        const after = (await inProcessHead(c)).headers
        assert.deepStrictEqual(after, before)
        assert.notStrictEqual((await listed(c))?.dataLoaded, true)
    })

    it('reports oplog id -1 and checkpoint time 0 after a drop', async function () {
        const c = fresh()
        await post(c, [{ id: 'a' }]).expect(200)
        await dbaCommand({ command: 'flush', collection: c }).expect(200)
        await dbaCommand({ command: 'drop', collection: c }).expect(200)
        const { headers } = await inProcessHead(c)
        assert.strictEqual(headers['x-last-oplog-id'], -1)
        assert.strictEqual(headers['x-last-checkpoint-time'], 0)
    })

    it('returns the same headers as HTTP HEAD', async function () {
        const c = fresh()
        await post(c, [{ id: 'a' }]).expect(200)
        await dbaCommand({ command: 'flush', collection: c }).expect(200)
        await post(c, [{ id: 'b' }]).expect(200)
        const inProcess = (await inProcessHead(c)).headers
        const http = await httpHead(c)
        assert.strictEqual(http['x-last-oplog-id'], String(inProcess['x-last-oplog-id']))
        assert.strictEqual(http['x-last-checkpoint-time'], String(inProcess['x-last-checkpoint-time']))
    })

    it('rejects an invalid collection name', async function () {
        const result = await inProcessHead('..%2Fescape')
        assert.strictEqual(result.statusCode, 400)
    })
})

describe('checkpoint request', function () {
    it('serves latest.json as JSON, also when the client asks for NDJSON', async function () {
        const c = fresh()
        await post(c, [{ id: 'a' }]).expect(200)
        await dbaCommand({ command: 'flush', collection: c }).expect(200)
        assert.ok(fs.existsSync(path.join(dataDir, 'checkpoint', c, 'latest.json')))
        const res = await request(server).get(`/db/${c}?returnType=checkPoint`).set('Accept', 'application/x-ndjson').expect(200)
        assert.match(res.headers['content-type'], /^application\/json/)
        assert.strictEqual(res.headers['content-encoding'], undefined)
        assert.ok(res.body.data.a)
    })
})
