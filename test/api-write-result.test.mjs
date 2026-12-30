//寫入類呼叫resolve而結果表示未寫入者: 回該站固定詞彙之{ err }(不轉發ORM訊息), 不派送, 原因經伺服端error事件通報一則; 以reject回報者回同一詞彙(各函數見api-db-error)
//寫入不確認(連線字串之w=0)時不據寫入結果之計數判失敗, 判定與資料庫驅動一致
//規格出處: sgud/rule/rulebook.md R11
import assert from 'assert'
import mongodb from 'mongodb'
import { importServer } from './tools/fakeDbHook.mjs'
import { getStore } from './tools/fakeWorm.mjs'
import { startServer } from './tools/serverHarness.mjs'


let SENT = 'ORM-MSG-SENTINEL'
let PWD = 'PwdSentinel1819'
let URL_DB = `mongodb://admin:${PWD}@fake:27017/?authSource=admin`
let NOT_WRITTEN = 'not written'

let SEED = () => [
    { topic: 't1', id: 'q1', input: 'in1', output: null, state: 'ready' },
    { topic: 't1', id: 'q2', input: 'in2', output: null, state: 'ready' },
]


describe('api-write-result', function() {
    this.timeout(30000)

    let cl = 'c_write_result'
    let h = null
    let C = null
    let S = null
    let st = null

    before(async function() {
        h = await startServer(await importServer(), { mongoUrl: URL_DB, mongoCl: cl })
        st = getStore(URL_DB, 'wrunqws_test', cl)
    })

    after(async function() {
        await h.stop()
    })

    beforeEach(async function() {
        st.rows = SEED()
        st.resultNext = {}
        st.failNext = {}
        h.errors.length = 0
        C = await h.connect()
        S = await h.connect()
        assert.strictEqual(await S.exec('subTopic', { topic: 't1' }), 'success')
    })


    let recv = () => S.deliveries.filter((d) => d && !String(d.topic).startsWith('__flush__'))
    let notDelivered = async () => {
        await h.flush(C, [S])
        assert.deepStrictEqual(recv(), [], '不得派送')
    }
    let ids = () => st.rows.map((r) => r.id).filter((id) => ['q1', 'q2'].includes(id))

    //reported, error事件恰一則, 為{ msg, err }
    let reported = (msg, err) => assert.deepStrictEqual(h.errors, [{ msg, err }])


    for (let [label, result] of [
        ['唯一索引衝突(nInserted:0)', { n: 1, nInserted: 0, ok: 1 }],
        ['ok:0', { n: 1, nInserted: 1, ok: 0 }],
    ]) {
        it(`pushQueue: ${label}回can not push queue, 不派送; 結果未附原因者通報${NOT_WRITTEN}`, async function() {
            st.resultNext.insert = [result]

            assert.deepStrictEqual(await C.exec('pushQueue', { topic: 't1', input: 'x' }), { err: 'can not push queue' })
            reported('can not push queue', NOT_WRITTEN)

            await notDelivered()
        })
    }

    //唯一索引衝突(code為11000)與其他失敗皆回同一詞彙, 不含其訊息
    for (let [label, code] of [
        ['11000(唯一索引衝突)', 11000],
        ['11600(其他錯誤)', 11600],
        ['字串11000', '11000'],
        ['未帶code', undefined],
    ]) {
        it(`pushQueue: insert以code ${label} reject回can not push queue, 不派送`, async function() {
            st.failNext.insert = code === undefined ? SENT : { code, toJSON: () => SENT }

            assert.deepStrictEqual(await C.exec('pushQueue', { topic: 't1', input: 'x' }), { err: 'can not push queue' })

            await notDelivered()
            assert.deepStrictEqual(st.rows.filter((r) => r.topic === 't1').map((r) => r.id), ['q1', 'q2'], '不得新增')
        })
    }

    for (let [label, result, reason] of [
        ['逐筆ok:0(帶ORM訊息)', [{ n: 1, nInserted: 0, nModified: 0, ok: 0, err: SENT }], SENT],
        ['ok:0且n:0(不視為查無id)', [{ n: 0, nInserted: 0, nModified: 0, ok: 0, err: SENT }], SENT],
        ['空結果陣列', [], NOT_WRITTEN],
    ]) {
        it(`modifyQueue: ${label}回can not modify queue, 不派送; 原因經error事件通報`, async function() {
            st.resultNext.save = [result]

            assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', output: 'o', state: 'finish' }), { err: 'can not modify queue' })
            reported('can not modify queue', reason)

            await notDelivered()
        })
    }

    for (let [func, input, msg] of [
        ['delQueueByTopic', { topic: 't1' }, 'can not delete queue by topic'],
        ['delQueueByID', { id: 'q1' }, 'can not delete queue by id'],
        ['delQueueByIDs', { ids: ['q1'] }, 'can not delete queue by ids'],
        ['delQueueByMatches', { find: { id: 'q1' } }, 'can not delete queue by matches'],
    ]) {
        it(`${func}: ok:0回${msg}, 資料不變; 原因經error事件通報`, async function() {
            for (let [result, reason] of [
                [{ n: 0, nDeleted: 0, ok: 0 }, NOT_WRITTEN],
                [{ n: 0, nDeleted: 0, ok: 0, err: SENT }, SENT],
            ]) {
                h.errors.length = 0
                st.resultNext.delAll = [result]

                assert.deepStrictEqual(await C.exec(func, input), { err: msg })

                assert.deepStrictEqual(ids(), ['q1', 'q2'])
                reported(msg, reason)
            }
        })
    }

    it('通報之原因遮除連線密碼', async function() {
        st.resultNext.save = [[{ n: 1, nInserted: 0, nModified: 0, ok: 0, err: `${SENT} at ${URL_DB} for ${PWD}` }]]

        assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', output: 'o', state: 'finish' }), { err: 'can not modify queue' })

        assert.strictEqual(h.errors.length, 1)
        assert.ok(h.errors[0].err.startsWith(SENT) && !h.errors[0].err.includes(PWD), h.errors[0].err)
    })

    it('寫入成功與查無id者不通報', async function() {
        assert.strictEqual(await C.exec('pushQueue', { topic: 't9', input: 'x' }), 'success')
        assert.strictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', output: 'o', state: 'finish' }), 'success')
        assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'none', output: 'o', state: 'finish' }), { err: 'can not find id' })
        assert.strictEqual(await C.exec('delQueueByIDs', { ids: [] }), 'success')
        assert.strictEqual(await C.exec('delQueueByIDs', { ids: ['q1', 'none'] }), 'success')
        assert.deepStrictEqual(h.errors, [])
    })

    //mongoUrl帶w=0者驅動不回報寫入結果(nInserted、n恆為0), 照成功處理; 期望值另以真驅動解析同一連線字串核對
    for (let [label, url, ack] of [
        ['?w=0', 'mongodb://fake/?w=0', false],
        ['他參數之後之大寫W=0', 'mongodb://fake/?retryWrites=true&W=0', false],
        ['w=0之後另有參數', 'mongodb://fake/?w=0&journal=false', false],
        ['w=00', 'mongodb://fake/?w=00', false],
        ['w=0.0', 'mongodb://fake/?w=0.0', false],
        ['值經編碼w=%30', 'mongodb://fake/?w=%30', false],
        ['鍵經編碼%77=0', 'mongodb://fake/?%77=0', false],
        ['多主機', 'mongodb://fake1:27017,fake2:27018/db?replicaSet=r&w=0', false],
        ['帶帳密(密碼含編碼之?與&)', 'mongodb://u:p%3Fw%3D1%26@fake/db?w=0', false],
        ['w=01', 'mongodb://fake/?w=01', true],
        ['w=1', 'mongodb://fake/?w=1', true],
        ['w=10', 'mongodb://fake/?w=10', true],
        ['w=majority', 'mongodb://fake/?w=majority', true],
        ['未給w', 'mongodb://fake/?retryWrites=false', true],
        ['無查詢參數', 'mongodb://fake', true],
        ['他參數之值含w=0', 'mongodb://fake/?appName=w%3D0', true],
        ['鍵以w結尾而非w', 'mongodb://fake/?appName=x&w=1&proxyHost=w', true],
        ['路徑含w=0而非查詢參數', 'mongodb://fake/w=0', true],
        ['密碼含w=0', 'mongodb://u:%3Fw%3D0@fake/', true],
    ]) {
        it(`前提: 真驅動解析mongoUrl為${label}者, 寫入${ack ? '須確認' : '不確認'}`, function() {
            assert.strictEqual(new mongodb.MongoClient(url).options.writeConcern?.w === 0, !ack)
        })

        it(`mongoUrl為${label}: 寫入結果之計數0${ack ? '視為未寫入' : '不視為未寫入'}`, async function() {
            let h2 = await startServer(await importServer(), { mongoUrl: url, mongoCl: cl })
            try {
                let st2 = getStore(url, 'wrunqws_test', cl)
                st2.rows = SEED()
                st2.resultNext = {
                    insert: [{ n: 1, nInserted: 0, ok: 1 }],
                    save: [[{ n: 0, nInserted: 0, nModified: 0, ok: 1 }]],
                }
                let C2 = await h2.connect()

                let r1 = await C2.exec('pushQueue', { topic: 't1', input: 'x' })
                let r2 = await C2.exec('modifyQueue', { topic: 't1', id: 'q1', output: 'o', state: 'finish' })

                assert.deepStrictEqual([r1, r2], ack ? [{ err: 'can not push queue' }, { err: 'can not find id' }] : ['success', 'success'])
            }
            finally {
                await h2.stop()
            }
        })
    }

    it('刪除類: 無命中(n:0, ok:1)仍為success', async function() {
        assert.strictEqual(await C.exec('delQueueByTopic', { topic: 'none' }), 'success')
        assert.strictEqual(await C.exec('delQueueByID', { id: 'none' }), 'success')
        assert.strictEqual(await C.exec('delQueueByIDs', { ids: ['none'] }), 'success')
        assert.strictEqual(await C.exec('delQueueByMatches', { find: { id: 'none' } }), 'success')
        assert.deepStrictEqual(ids(), ['q1', 'q2'])
    })

})
