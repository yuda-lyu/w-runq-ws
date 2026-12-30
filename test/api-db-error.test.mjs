//資料庫以例外回報之失敗: 用戶端只得各函數之固定詞彙, 原錯誤經伺服端之error事件交操作者(連線憑證已遮除), 不派送
//規格出處: sgud/rule/rulebook.md R11; 診斷輸出與遮罩(對外之錯誤值與error事件遮除憑證)
import assert from 'assert'
import { importServer } from './tools/fakeDbHook.mjs'
import { getStore } from './tools/fakeWorm.mjs'
import { startServer, emitExec } from './tools/serverHarness.mjs'


let PWD = 'PwdSentinel1819'
let URL_DB = `mongodb://admin:${PWD}@fake:27017/?authSource=admin`
let DETAIL = 'E-DETAIL-SENTINEL'

//各函數: [函數, 輸入, 使其失敗之資料庫操作, 固定詞彙]
let CASES = [
    ['pushQueue', { topic: 't1', input: 'x' }, 'insert', 'can not push queue'],
    ['modifyQueue', { topic: 't1', id: 'q1', output: 'o', state: 'finish' }, 'select', 'can not modify queue'],
    ['modifyQueue', { topic: 't1', id: 'q1', output: 'o', state: 'finish' }, 'save', 'can not modify queue'],
    ['delQueueByTopic', { topic: 't1' }, 'delAll', 'can not delete queue by topic'],
    ['delQueueByID', { id: 'q1' }, 'delAll', 'can not delete queue by id'],
    ['delQueueByIDs', { ids: ['q1'] }, 'delAll', 'can not delete queue by ids'],
    ['delQueueByMatches', { find: { id: 'q1' } }, 'delAll', 'can not delete queue by matches'],
    ['getQueueByTopic', { topic: 't1' }, 'select', 'can not get queue by topic'],
    ['getQueueByID', { id: 'q1' }, 'select', 'can not get queue by id'],
    ['getQueueByIDs', { ids: ['q1'] }, 'select', 'can not get queue by ids'],
    ['getQueueByMatches', { find: { id: 'q1' } }, 'select', 'can not get queue by matches'],
]


describe('api-db-error', function() {
    this.timeout(30000)

    let cl = 'c_db_error'
    let h = null
    let C = null
    let S = null
    let st = null

    before(async function() {
        h = await startServer(await importServer(), { mongoUrl: URL_DB, mongoCl: cl })
        st = getStore(URL_DB, 'wrunqws_test', cl)
        C = await h.connect()
        S = await h.connect()
        assert.strictEqual(await S.exec('subTopic', { topic: 't1' }), 'success')
    })

    after(async function() {
        await h.stop()
    })

    beforeEach(function() {
        st.rows = [{ topic: 't1', id: 'q1', input: 'in1', output: null, state: 'ready' }]
        st.failNext = {}
        S.deliveries.length = 0
        h.errors.length = 0
    })


    for (let [func, input, op, msg] of CASES) {

        it(`${func}(${op}失敗): 回${msg}, 不含原訊息; 原錯誤經error事件通報一則, 憑證已遮除; 資料不變、不派送`, async function() {
            let err = new Error(`${DETAIL} connect to ${URL_DB} failed for ${PWD}`)
            err.code = 13
            st.failNext[op] = err

            let r = await C.exec(func, input)

            assert.deepStrictEqual(r, { err: msg })
            assert.ok(!(op in st.failNext), '前提: 注入之失敗已被使用')
            assert.strictEqual(h.errors.length, 1)
            let e = h.errors[0]
            assert.deepStrictEqual(Object.keys(e), ['msg', 'err'])
            assert.strictEqual(e.msg, msg)
            assert.ok(e.err instanceof Error)
            assert.ok(e.err.message.indexOf(DETAIL) === 0, `操作者看得到原訊息: ${e.err.message}`)
            assert.strictEqual(e.err.code, 13)
            assert.ok(!`${e.err.message}\n${e.err.stack}`.includes(PWD), '不得含連線密碼')
            assert.strictEqual(err.message.includes(PWD), true, '不改寫原錯誤')
            await h.flush(C, [S])
            assert.deepStrictEqual(S.deliveries.filter((d) => d.topic === 't1'), [])
            assert.deepStrictEqual(st.rows.filter((x) => x.topic === 't1'), [{ topic: 't1', id: 'q1', input: 'in1', output: null, state: 'ready' }])
        })

        it(`${func}(${op}失敗): 拋出值非Error者(字串、undefined、null、物件)亦回固定詞彙`, async function() {
            for (let v of [DETAIL, undefined, null, { DETAIL }]) {
                st.failNext[op] = v
                assert.deepStrictEqual(await C.exec(func, input), { err: msg }, String(v))
            }
            assert.deepStrictEqual(h.errors.map((e) => e.msg), Array(4).fill(msg))
        })

    }

    for (let [label, fun, nLog] of [
        ['無error監聽者', null, 0],
        ['error監聽者自身拋錯', () => {
            throw new Error('in error listener')
        }, 1],
    ]) {
        it(`${label}: 照回固定詞彙, 不影響其後之呼叫; 主控台輸出${nLog}則(以本套件名稱標示), 不含連線密碼`, async function() {
            let orig = console.error
            let logs = []
            console.error = (...args) => {
                logs.push(args.map((v) => (typeof v === 'string' ? v : JSON.stringify(v))).join(' '))
            }
            let fs = h.wcs.listeners('error')
            fs.forEach((f) => h.wcs.off('error', f))
            if (fun !== null) {
                h.wcs.on('error', fun)
            }
            try {
                st.failNext.select = new Error(`${DETAIL} ${PWD}`)
                assert.deepStrictEqual(await emitExec(h.wcs, 'getQueueByID', { id: 'q1' }, { clientId: 'x' }), { err: 'can not get queue by id' })
                assert.strictEqual((await emitExec(h.wcs, 'getQueueByID', { id: 'q1' }, { clientId: 'x' })).length, 1)
            }
            finally {
                console.error = orig
                if (fun !== null) {
                    h.wcs.off('error', fun)
                }
                fs.forEach((f) => h.wcs.on('error', f))
            }
            assert.strictEqual(logs.length, nLog)
            assert.ok(logs.every((l) => l.includes('w-runq-ws') && !l.includes(PWD)), logs.join(' | '))
        })
    }

})
