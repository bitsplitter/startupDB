/*
A read of a collection that does not exist leaves an empty placeholder in memory. ensureCollection must still create the
collection with the options it was asked for.
*/
const request = require('supertest')
const assert = require('assert')
const express = require('express')
const fs = require('fs')
const path = require('path')
const startupDB = require('../dist/server.js')

const root = path.join(__dirname, '..', 'tmp')
fs.mkdirSync(root, { recursive: true })
const dataDir = fs.mkdtempSync(path.join(root, 'ensureAfterRead-'))

const app = express()
app.use(express.json())
app.use('/db', startupDB.db({ dataFiles: dataDir }))
const server = app.listen(0, '127.0.0.1')

const J = { 'Content-Type': 'application/json' }
const post = (collection, body) => request(server).post(`/db/${collection}`).set(J).send(body)
const get = (collection) => request(server).get(`/db/${collection}`)
const dbaCommand = (body) => request(server).post('/db').set(J).send(body).expect(200)
const ensureArray = (collection) => dbaCommand({ command: 'ensureCollection', collection, options: { storageType: 'array' } })
const rows = (n) => Array.from({ length: n }, (_, i) => ({ ean: 'e' + (i + 1), qty: 1 }))
const readBack = async (collection) => (await get(collection).expect(200)).body

describe('ensureCollection after a read of a collection that does not exist', function () {
    after(function () {
        server.close()
        fs.rmSync(dataDir, { recursive: true, force: true })
    })

    it('an array collection keeps every row', async function () {
        const c = 'shard/read-first'
        await get(c).expect(200)
        await ensureArray(c)
        for (const row of rows(3)) await post(c, [row]).expect(200)
        assert.deepStrictEqual(await readBack(c), rows(3))
    })

    it('and keeps them after a flush and a reload', async function () {
        const c = 'shard/read-first'
        await dbaCommand({ command: 'flush', collection: c, options: { archive: false } })
        await dbaCommand({ command: 'clearCache', collection: c })
        assert.deepStrictEqual(await readBack(c), rows(3))
    })

    it('a read while the collection is created does not undo it', async function () {
        const c = 'shard/read-meanwhile'
        await Promise.all([get(c), ensureArray(c), get(c), ensureArray(c)])
        for (const row of rows(3)) await post(c, [row]).expect(200)
        assert.deepStrictEqual(await readBack(c), rows(3))
    })

    it('a collection that was written to keeps its storage type', async function () {
        const c = 'objects'
        await post(c, [{ id: 'a' }]).expect(200)
        await ensureArray(c)
        await post(c, [{ id: 'b' }]).expect(200)
        const found = await readBack(c)
        assert.deepStrictEqual(found.map(({ id }) => id).sort(), ['a', 'b'])
    })
})
