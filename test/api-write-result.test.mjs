//寫入類呼叫resolve而結果表示未寫入者: 回該站固定詞彙之{ err }(不轉發ORM訊息), 不派送
//ORM失敗以reject回報者沿用{ err }(見api-input-validate、api-deliver-isolation), 唯pushQueue之唯一索引衝突(code為11000)回固定詞彙
//規格出處: sgud/rule/rulebook.md R11
import assert from 'assert'
import { importServer } from './tools/fakeDbHook.mjs'
import { getStore } from './tools/fakeWorm.mjs'
import { startServer } from './tools/serverHarness.mjs'


let SENT = 'ORM-MSG-SENTINEL'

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
        h = await startServer(await importServer(), { mongoCl: cl })
        st = getStore('mongodb://fake', 'wrunqws_test', cl)
    })

    after(async function() {
        await h.stop()
    })

    beforeEach(async function() {
        st.rows = SEED()
        st.resultNext = {}
        st.failNext = {}
        C = await h.connect()
        S = await h.connect()
        await S.exec('subTopic', { topic: 't1' })
    })


    let recv = () => S.deliveries.filter((d) => d && !String(d.topic).startsWith('__flush__'))
    let notDelivered = async () => {
        await h.flush(C, [S])
        assert.deepStrictEqual(recv(), [], '不得派送')
    }
    let ids = () => st.rows.map((r) => r.id).filter((id) => ['q1', 'q2'].includes(id))


    for (let [label, result] of [
        ['唯一索引衝突(nInserted:0)', { n: 1, nInserted: 0, ok: 1 }],
        ['ok:0', { n: 1, nInserted: 1, ok: 0 }],
    ]) {
        it(`pushQueue: ${label}回can not push queue, 不派送`, async function() {
            st.resultNext.insert = [result]

            assert.deepStrictEqual(await C.exec('pushQueue', { topic: 't1', input: 'x' }), { err: 'can not push queue' })

            await notDelivered()
        })
    }

    //w-orm-mongodb自1.2.88起以reject回報唯一索引衝突; code非數字11000者屬其他失敗, 沿用其訊息
    for (let [label, code, err] of [
        ['11000(唯一索引衝突)回can not push queue', 11000, 'can not push queue'],
        ['11600(其他錯誤)回其訊息', 11600, SENT],
        ['字串11000回其訊息', '11000', SENT],
        ['未帶code回其訊息', undefined, SENT],
    ]) {
        it(`pushQueue: insert以code ${label}, 不派送`, async function() {
            st.failNext.insert = code === undefined ? SENT : { code, toJSON: () => SENT }

            assert.deepStrictEqual(await C.exec('pushQueue', { topic: 't1', input: 'x' }), { err })

            await notDelivered()
            assert.deepStrictEqual(st.rows.filter((r) => r.topic === 't1').map((r) => r.id), ['q1', 'q2'], '不得新增')
        })
    }

    for (let [label, result] of [
        ['逐筆ok:0(帶ORM訊息)', [{ n: 1, nInserted: 0, nModified: 0, ok: 0, err: SENT }]],
        ['ok:0且n:0(不視為查無id)', [{ n: 0, nInserted: 0, nModified: 0, ok: 0, err: SENT }]],
        ['空結果陣列', []],
    ]) {
        it(`modifyQueue: ${label}回can not modify queue, 不派送`, async function() {
            st.resultNext.save = [result]

            assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', output: 'o', state: 'finish' }), { err: 'can not modify queue' })

            await notDelivered()
        })
    }

    for (let [func, input, msg] of [
        ['delQueueByTopic', { topic: 't1' }, 'can not delete queue by topic'],
        ['delQueueByID', { id: 'q1' }, 'can not delete queue by id'],
        ['delQueueByIDs', { ids: ['q1'] }, 'can not delete queue by ids'],
        ['delQueueByMatches', { find: { id: 'q1' } }, 'can not delete queue by matches'],
    ]) {
        it(`${func}: ok:0回${msg}, 資料不變`, async function() {
            st.resultNext.delAll = [{ n: 0, nDeleted: 0, ok: 0 }]

            assert.deepStrictEqual(await C.exec(func, input), { err: msg })

            assert.deepStrictEqual(ids(), ['q1', 'q2'])
        })
    }

    it('delQueueByIDs: 部分失敗回can not delete queue by ids(成功者已刪, 無交易)', async function() {
        st.resultNext.delAll = [undefined, { n: 0, nDeleted: 0, ok: 0 }]

        assert.deepStrictEqual(await C.exec('delQueueByIDs', { ids: ['q1', 'q2'] }), { err: 'can not delete queue by ids' })

        assert.deepStrictEqual(ids(), ['q2'])
    })

    //mongoUrl帶w=0者驅動不回報寫入結果(nInserted、n恆為0), 照成功處理; 只認查詢參數w之值恰為0者
    for (let [label, url, ack] of [
        ['?w=0', 'mongodb://fake/?w=0', false],
        ['他參數之後之大寫W=0', 'mongodb://fake/?retryWrites=true&W=0', false],
        ['w=0之後另有參數', 'mongodb://fake/?w=0&journal=false', false],
        ['w=01', 'mongodb://fake/?w=01', true],
        ['w=1', 'mongodb://fake/?w=1', true],
        ['路徑含w=0而非查詢參數', 'mongodb://fake/w=0', true],
    ]) {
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
