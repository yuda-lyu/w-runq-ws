//真實資料庫(MongoDB運算子於此才有意義): 傳入之物件型id、ids、find、topic不得擴大查詢或刪除之命中; modifyQueue不得新增無主題之列;
//可寫入之內容皆可讀回, 不可存放者回固定詞彙而不改存; 依ids之分批查詢與刪除
//測試自建MongoDB容器(docker, 名稱w-runq-ws-test-開頭, 測完移除); 伺服端為本套件之src(環境變數RQ_SERVER_SRC可指定改前副本)
//規格出處: sgud/rule/rulebook.md R3、R9、R10
import assert from 'assert'
import mongodb from 'mongodb'
import WOrm from 'w-orm-mongodb/src/WOrmMongodb.mjs'
import { startContainer, stopContainer } from './tools/mongoContainer.mjs'
import { importServerReal } from './tools/fakeDbHook.mjs'
import { startServer } from './tools/serverHarness.mjs'


let ctName = `w-runq-ws-test-input-${process.pid}`

let SEED = () => [
    { topic: 't1', id: 'q1', input: 'in1', output: null, state: 'ready' },
    { topic: 't2', id: 'q2', input: 'in2', output: null, state: 'ready' },
    { topic: 't1', id: 'q3', input: 'in3', output: null, state: 'ready' },
]

let ERR_ID = { err: 'invalid id: must be a non-empty string' }
let ERR_IDS = { err: 'invalid ids: must be an array of non-empty strings' }
let ERR_VALUE = { err: 'invalid find: values must be string, number, boolean or null' }


describe('api-mongo-input', function() {

    let h = null
    let C = null
    let db = null
    let url = null
    let WRunqwsServer = null

    before(async function() {
        this.timeout(300000)
        url = (await startContainer(ctName)).url
        db = WOrm({ url, db: 'wrunqws_test', cl: 'queues' })
        WRunqwsServer = await importServerReal()
        h = await startServer(WRunqwsServer, { mongoUrl: url })
        C = await h.connect()
    })

    after(async function() {
        this.timeout(60000)
        try {
            if (h) {
                await h.stop()
            }
        }
        finally {
            await stopContainer(ctName)
        }
    })

    beforeEach(async function() {
        await db.delAll({})
        await db.insert(SEED())
    })


    //dbRows, 資料庫現有之'topic:id'(排序)
    let dbRows = async () => {
        let rs = await db.select({})
        return rs.filter((r) => !String(r.topic).startsWith('__flush__')).map((r) => `${r.topic}:${r.id}:${r.state}`).sort()
    }
    let ALL = ['t1:q1:ready', 't1:q3:ready', 't2:q2:ready']


    it('delQueueByID、getQueueByID: 運算子物件不再擴大命中', async function() {
        for (let id of [{ $ne: null }, { $gt: '' }, { $in: ['q1', 'q2'] }]) {
            assert.deepStrictEqual(await C.exec('getQueueByID', { id }), ERR_ID)
            assert.deepStrictEqual(await C.exec('delQueueByID', { id }), ERR_ID)
        }
        assert.deepStrictEqual(await dbRows(), ALL)
    })

    it('delQueueByIDs、getQueueByIDs: 元素之運算子物件不再擴大命中, 字串不再逐字元處理', async function() {
        for (let ids of [[{ $ne: null }], ['q1', { $gt: '' }], 'q1', { a: 'q1' }]) {
            assert.deepStrictEqual(await C.exec('getQueueByIDs', { ids }), ERR_IDS)
            assert.deepStrictEqual(await C.exec('delQueueByIDs', { ids }), ERR_IDS)
        }
        assert.deepStrictEqual(await dbRows(), ALL)
    })

    it('delQueueByMatches、getQueueByMatches: 運算子與空條件不再擴大命中', async function() {
        for (let find of [{ id: { $ne: null } }, { id: { $gt: '' } }, { topic: { $in: ['t1', 't2'] } }]) {
            assert.deepStrictEqual(await C.exec('getQueueByMatches', { find }), ERR_VALUE)
            assert.deepStrictEqual(await C.exec('delQueueByMatches', { find }), ERR_VALUE)
        }
        for (let find of [{ $or: [{ id: 'q1' }, { id: 'q2' }] }, {}]) {
            let r1 = await C.exec('getQueueByMatches', { find })
            let r2 = await C.exec('delQueueByMatches', { find })
            assert.ok(/^invalid find: /.test(r1.err) && /^invalid find: /.test(r2.err), JSON.stringify([r1, r2]))
        }
        assert.deepStrictEqual(await dbRows(), ALL)
    })

    it('getQueueByTopic: 運算子物件不再取得其他主題之資料', async function() {
        for (let topic of [{ $ne: null }, { $gt: '' }, { $in: ['t1', 't2'] }]) {
            assert.deepStrictEqual(await C.exec('getQueueByTopic', { topic }), { err: 'invalid topic: must be a non-empty string' })
        }
    })

    it('modifyQueue: 不存在之id不新增資料, 自報他主題不寫入, 物件型id不再回success', async function() {
        let base = { input: 'x', output: 'o', state: 'finish' }
        assert.deepStrictEqual(await C.exec('modifyQueue', { ...base, topic: 't2', id: 'nope' }), { err: 'can not find id' })
        assert.deepStrictEqual(await C.exec('modifyQueue', { ...base, topic: 't2', id: 'q1' }), { err: 'topic does not match id' })
        for (let id of [{ $ne: null }, 123, '']) {
            assert.deepStrictEqual(await C.exec('modifyQueue', { ...base, topic: 't2', id }), ERR_ID)
        }
        assert.deepStrictEqual(await dbRows(), ALL)
    })

    it('modifyQueue: 資料庫逐筆寫入失敗(output含NUL鍵, ORM回ok:0)回錯、不派送、資料不變', async function() {
        let S = await h.connect()
        assert.strictEqual(await S.exec('subTopic', { topic: 't1' }), 'success')

        assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', output: { 'a\u0000b': 1 }, state: 'finish' }), { err: 'can not modify queue' })

        await h.flush(C, [S])
        assert.deepStrictEqual(S.deliveries.filter((d) => d.topic === 't1'), [])
        assert.deepStrictEqual(await dbRows(), ALL)
        assert.strictEqual((await db.select({ id: 'q1' }))[0].output, null)
    })

    it('input、output之內容含NUL之字串值: 可寫入, 並可以id與主題原樣讀回、可刪除', async function() {
        let input = { v: 'a\u0000b', list: ['\u0000'] }
        let output = 'done\u0000'
        assert.strictEqual(await C.exec('pushQueue', { topic: 'nul', input }), 'success')
        let [r] = await C.exec('getQueueByTopic', { topic: 'nul' })
        assert.deepStrictEqual(r.input, input)

        assert.strictEqual(await C.exec('modifyQueue', { topic: 'nul', id: r.id, output, state: 'finish' }), 'success')
        let [r2] = await C.exec('getQueueByID', { id: r.id })
        assert.deepStrictEqual([r2.input, r2.output, r2.state], [input, output, 'finish'])

        assert.strictEqual(await C.exec('delQueueByID', { id: r.id }), 'success')
        assert.deepStrictEqual(await C.exec('getQueueByTopic', { topic: 'nul' }), [])
    })

    it('input、output之內容含孤立代理碼元或含NUL之鍵: 回固定詞彙, 不寫入(不改存為他字)', async function() {
        for (let v of ['a\uD800', { k: ['\uDC00'] }, { 'a\uD800': 1 }, { 'a\u0000b': 1 }]) {
            assert.deepStrictEqual(await C.exec('pushQueue', { topic: 't1', input: v }), { err: 'can not push queue' }, JSON.stringify(v))
            assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', output: v, state: 'finish' }), { err: 'can not modify queue' }, JSON.stringify(v))
        }
        assert.deepStrictEqual(await dbRows(), ALL)
        assert.strictEqual((await db.select({ id: 'q1' }))[0].output, null)
    })

    it('主題、id、state、條件值含NUL或孤立代理碼元: 回固定詞彙, 不寫入、不刪除', async function() {
        for (let v of ['a\u0000', '\uD800a']) {
            let err = (name) => ({ err: `invalid ${name}: must not contain NUL or lone surrogates` })
            assert.deepStrictEqual(await C.exec('pushQueue', { topic: v, input: 'x' }), err('topic'))
            assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', output: 'o', state: v }), err('state'))
            assert.deepStrictEqual(await C.exec('delQueueByIDs', { ids: ['q1', v] }), err('ids'))
            assert.deepStrictEqual(await C.exec('delQueueByMatches', { find: { topic: 't1', state: v } }), { err: 'invalid find: values must not contain NUL or lone surrogates' })
        }
        assert.deepStrictEqual(await dbRows(), ALL)
    })

    it('getQueueByIDs、delQueueByIDs: 跨批(1001個id, 含重複)依ids逐一對應, 只刪所列者', async function() {
        let ids = Array.from({ length: 1001 }, (v, i) => `b${i}`)
        await db.insert(ids.map((id) => ({ topic: 't9', id, input: id, output: null, state: 'ready' })))
        let q = ['none', ...ids, 'b500', 'b0']

        let r = await C.exec('getQueueByIDs', { ids: q })
        assert.strictEqual(r.length, q.length)
        assert.ok(r.every((l, i) => (q[i] === 'none' ? l.length === 0 : l.length === 1 && l[0].id === q[i] && l[0].input === q[i])))

        assert.strictEqual(await C.exec('delQueueByIDs', { ids: q }), 'success')
        assert.deepStrictEqual(await dbRows(), ALL)
    })

    it('資料庫以例外回報之失敗(唯一索引衝突): 用戶端得固定詞彙, 伺服端error事件含原錯誤之代碼', async function() {
        let client = new mongodb.MongoClient(url)
        try {
            await client.db('wrunqws_test').collection('queues_err').createIndex({ topic: 1 }, { unique: true })
        }
        finally {
            await client.close()
        }
        let h2 = await startServer(WRunqwsServer, { mongoUrl: url, mongoCl: 'queues_err' })
        try {
            let C2 = await h2.connect()
            assert.strictEqual(await C2.exec('pushQueue', { topic: 'dup', input: 1 }), 'success')
            assert.deepStrictEqual(await C2.exec('pushQueue', { topic: 'dup', input: 2 }), { err: 'can not push queue' })
            assert.deepStrictEqual(h2.errors.map((e) => [e.msg, e.err.code]), [['can not push queue', 11000]])
        }
        finally {
            await h2.stop()
        }
    })

    it('pushQueue: 唯一索引衝突(ORM回nInserted:0或以code 11000 reject)回錯、不派送、不新增', async function() {
        let client = new mongodb.MongoClient(url)
        try {
            await client.db('wrunqws_test').collection('queues_uniq').createIndex({ topic: 1 }, { unique: true })
        }
        finally {
            await client.close()
        }
        let h2 = await startServer(WRunqwsServer, { mongoUrl: url, mongoCl: 'queues_uniq' })
        try {
            let C2 = await h2.connect()
            let S = await h2.connect()
            assert.strictEqual(await S.exec('subTopic', { topic: 'dup' }), 'success')

            assert.strictEqual(await C2.exec('pushQueue', { topic: 'dup', input: 1 }), 'success')
            assert.deepStrictEqual(await C2.exec('pushQueue', { topic: 'dup', input: 2 }), { err: 'can not push queue' })

            await h2.flush(C2, [S])
            assert.deepStrictEqual(S.deliveries.filter((d) => d.topic === 'dup').map((d) => d.input), [1])
            let rs = await WOrm({ url, db: 'wrunqws_test', cl: 'queues_uniq' }).select({ topic: 'dup' })
            assert.deepStrictEqual(rs.map((r) => r.input), [1])
        }
        finally {
            await h2.stop()
        }
    })

    it('mongoUrl帶w=0(驅動不回報寫入結果): pushQueue、modifyQueue不得判為失敗, 照寫入照派送', async function() {
        let h0 = await startServer(WRunqwsServer, { mongoUrl: `${url}/?w=0` })
        try {
            let C0 = await h0.connect()
            let S = await h0.connect()
            assert.strictEqual(await S.exec('subTopic', { topic: 't1' }), 'success')

            assert.strictEqual(await C0.exec('pushQueue', { topic: 't1', input: 'new' }), 'success')
            assert.strictEqual(await C0.exec('modifyQueue', { topic: 't1', id: 'q1', output: 'o', state: 'finish' }), 'success')

            await h0.flush(C0, [S])
            assert.deepStrictEqual(S.deliveries.filter((d) => d.topic === 't1').map((d) => `${d.input}:${d.state}`), ['new:ready', 'in1:finish'])

            //未確認之寫入於回覆後才可能落地, 以資料庫狀態為準輪詢(上限5秒)
            let states = async () => (await db.select({ topic: 't1' })).map((r) => `${r.input}:${r.state}`).sort()
            let want = ['in1:finish', 'in3:ready', 'new:ready']
            for (let i = 0; i < 100 && JSON.stringify(await states()) !== JSON.stringify(want); i++) {
                await new Promise((resolve) => setTimeout(resolve, 50))
            }
            assert.deepStrictEqual(await states(), want)
        }
        finally {
            await h0.stop()
        }
    })

    it('合法輸入之行為不變: 查詢、修改(派送取紀錄值)與刪除', async function() {
        let S = await h.connect()
        assert.strictEqual(await S.exec('subTopic', { topic: 't1' }), 'success')

        assert.deepStrictEqual((await C.exec('getQueueByID', { id: 'q1' })).map((r) => r.input), ['in1'])
        assert.deepStrictEqual((await C.exec('getQueueByIDs', { ids: ['q1', 'q2'] })).map((l) => l.map((r) => r.id)), [['q1'], ['q2']])
        assert.deepStrictEqual((await C.exec('getQueueByMatches', { find: { topic: 't1', state: 'ready' } })).map((r) => r.id).sort(), ['q1', 'q3'])

        assert.strictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', input: 'CLIENT', output: 'done', state: 'finish' }), 'success')
        await h.flush(C, [S])
        assert.deepStrictEqual(S.deliveries.filter((d) => d.topic === 't1'), [{ topic: 't1', id: 'q1', input: 'in1', output: 'done', state: 'finish' }])
        assert.deepStrictEqual(await dbRows(), ['t1:q1:finish', 't1:q3:ready', 't2:q2:ready'])

        assert.strictEqual(await C.exec('delQueueByMatches', { find: { state: 'finish' } }), 'success')
        assert.strictEqual(await C.exec('delQueueByIDs', { ids: ['q3'] }), 'success')
        assert.strictEqual(await C.exec('delQueueByID', { id: 'q2' }), 'success')
        assert.deepStrictEqual(await dbRows(), [])
    })

})
