/*
Two processes share the data folder: one owns the collection, the other keeps a copy that it brings up to date with pullOplog.
A flush by the owner removes the oplog files the copy has not seen yet. The copy must notice, also when nothing is written afterwards.
*/
const request = require('supertest')
const assert = require('assert')
const express = require('express')
const fs = require('fs')
const path = require('path')

const dist = path.join(__dirname, '..', 'dist')
const root = path.join(__dirname, '..', 'tmp')
fs.mkdirSync(root, { recursive: true })
const dataDir = fs.mkdtempSync(path.join(root, 'pullAfterFlush-'))

// A fresh copy of the module has its own memory, like another process
const startProcess = function () {
    for (const file of Object.keys(require.cache)) if (file.startsWith(dist)) delete require.cache[file]
    const startupDB = require('../dist/server.js')
    const app = express()
    app.use(express.json())
    app.use(
        '/db',
        startupDB.beforeGet(async function (req, res, next, collection) {
            if (req.query.pull) await req.startupDB.pullOplog(collection)
            return { statusCode: 0 }
        })
    )
    app.use('/db', startupDB.db({ dataFiles: dataDir }))
    return app.listen(0, '127.0.0.1')
}
const owner = startProcess()
const reader = startProcess()

const J = { 'Content-Type': 'application/json' }
const post = (server, collection, body) => request(server).post(`/db/${collection}`).set(J).send(body).expect(200)
const flush = (server, collection) => request(server).post('/db').set(J).send({ command: 'flush', collection, options: { archive: false } }).expect(200)
const ids = async (server, collection, query = '') => (await request(server).get(`/db/${collection}${query}`).expect(200)).body.map(({ id }) => id).sort()
const pull = (server, collection) => ids(server, collection, '?pull=1')
const latest = (collection) => path.join(dataDir, 'checkpoint', collection, 'latest.json')

describe('pullOplog after another process flushed', function () {
    after(function () {
        owner.close()
        reader.close()
        fs.rmSync(dataDir, { recursive: true, force: true })
    })

    it('a copy from before the first checkpoint gets what it missed', async function () {
        const c = 'first'
        await post(owner, c, { id: 'a' })
        assert.deepStrictEqual(await pull(reader, c), ['a'])
        await post(owner, c, { id: 'b' })
        await flush(owner, c)
        assert.deepStrictEqual(await pull(reader, c), ['a', 'b'])
    })

    it('a copy from an earlier checkpoint gets what it missed', async function () {
        const c = 'later'
        await post(owner, c, { id: 'a' })
        await flush(owner, c)
        assert.deepStrictEqual(await pull(reader, c), ['a'])
        await post(owner, c, { id: 'b' })
        await flush(owner, c)
        assert.deepStrictEqual(await pull(reader, c), ['a', 'b'])
    })

    it('several pulls at the same time all get it, and the copy keeps following the oplog', async function () {
        const c = 'together'
        await post(owner, c, { id: 'a' })
        assert.deepStrictEqual(await pull(reader, c), ['a'])
        await post(owner, c, { id: 'b' })
        await flush(owner, c)
        for (const found of await Promise.all([1, 2, 3, 4].map(() => pull(reader, c)))) assert.deepStrictEqual(found, ['a', 'b'])
        await post(owner, c, { id: 'c' })
        assert.deepStrictEqual(await pull(reader, c), ['a', 'b', 'c'])
    })

    it('a read of a collection that did not exist yet does not hide the array collection its owner created', async function () {
        const c = 'shard'
        assert.deepStrictEqual(await pull(reader, c), [])
        await request(owner).post('/db').set(J).send({ command: 'ensureCollection', collection: c, options: { storageType: 'array' } }).expect(200)
        await post(owner, c, [{ ean: 'x' }, { ean: 'y' }])
        const { body } = await request(reader).get(`/db/${c}?pull=1`).expect(200)
        assert.deepStrictEqual(body, [{ ean: 'x' }, { ean: 'y' }])
    })

    it('a process does not load its own checkpoint again', async function () {
        const c = 'own'
        await post(owner, c, { id: 'a' })
        await flush(owner, c)
        // Same file with other content: only a process that loads it again sees the difference
        fs.writeFileSync(latest(c), fs.readFileSync(latest(c), 'utf8').replaceAll('"a"', '"z"'))
        assert.deepStrictEqual(await pull(owner, c), ['a'])
    })

    it('the checkpoint file does not hold the time it was made on this disk', async function () {
        const c = 'clean'
        for (const id of ['a', 'b']) {
            await post(owner, c, { id })
            await flush(owner, c)
        }
        assert.strictEqual('checkpointBirthtime' in JSON.parse(fs.readFileSync(latest(c), 'utf8')), false)
    })
})
