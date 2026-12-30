//用戶端之find檢查: 傳輸層會改寫成放寬或改變命中之條件值, 伺服端只看得到改寫後之值, 故於送出前回{ err }(與伺服端拒收同形), 送出呼叫數為0;
//其餘(合法值)照送, 伺服端收到之內容與命中不變
//規格出處: sgud/rule/rulebook.md R9
import assert from 'assert'
import vm from 'vm'
import { importServer, importClient } from './tools/fakeDbHook.mjs'
import { getStore } from './tools/fakeWorm.mjs'
import { startServer } from './tools/serverHarness.mjs'


let WRunqwsClient = await importClient()

let ERR_OBJ = { err: 'invalid find: must be a plain object' }
let ERR_KEY = { err: 'invalid find: keys must be queue fields' }
let ERR_VALUE = { err: 'invalid find: values must be string, finite number, boolean or null' }

let SEED = () => [
    { id: 'r1', topic: 't1', state: 'ready', timeStart: null },
    { id: 'r2', topic: 't1', state: 'finish', timeStart: 'x' },
    { id: 'r3', topic: 't2', state: 'ready', timeStart: 'x' },
]

//類別實例: 原型上之getter不被序列化
class Cond {
    constructor() {
        this.state = 'ready'
    }

    get topic() {
        return 't2'
    }
}

//會被傳輸層改寫之條件, 每列[說明, 產生條件之函數, 期望]
let REWRITTEN = [
    ['值為undefined(另有其他鍵)', () => ({ state: 'ready', timeStart: undefined }), ERR_VALUE],
    ['值為undefined(唯一鍵)', () => ({ timeStart: undefined }), ERR_VALUE],
    ['值為NaN', () => ({ state: 'ready', timeStart: NaN }), ERR_VALUE],
    ['值為Infinity', () => ({ state: 'ready', timeStart: Infinity }), ERR_VALUE],
    ['值為-Infinity', () => ({ state: 'ready', timeStart: -Infinity }), ERR_VALUE],
    ['值為函數', () => ({ state: 'ready', topic: () => 't1' }), ERR_VALUE],
    ['值為Symbol', () => ({ state: 'ready', topic: Symbol('t1') }), ERR_VALUE],
    ['值為Invalid Date', () => ({ state: 'ready', timeStart: new Date('x') }), ERR_VALUE],
    ['值為Number物件NaN', () => ({ state: 'ready', timeStart: new Number(NaN) }), ERR_VALUE], // eslint-disable-line no-new-wrappers
    ['值之toJSON回undefined', () => ({ state: 'ready', topic: { toJSON: () => undefined } }), ERR_VALUE],
    ['值之toJSON回null', () => ({ state: 'ready', timeStart: { toJSON: () => null } }), ERR_VALUE],
    ['值之toJSON回NaN', () => ({ state: 'ready', timeStart: { toJSON: () => NaN } }), ERR_VALUE],
    ['條件物件帶toJSON方法', () => ({ state: 'ready', topic: 't2', toJSON: () => ({ state: 'ready' }) }), ERR_VALUE],
    ['Symbol鍵', () => ({ state: 'ready', [Symbol('topic')]: 't2' }), ERR_KEY],
    ['類別實例(原型getter)', () => new Cond(), ERR_OBJ],
    ['Object.create(物件)之繼承屬性', () => Object.assign(Object.create({ topic: 't2' }), { state: 'ready' }), ERR_OBJ],
    //原型鏈取不到constructor者, cloneDeep會把複本之原型重置為一般物件, 故形狀須看原物件
    ['Object.create(無原型物件)之繼承屬性', () => Object.assign(Object.create(Object.assign(Object.create(null), { topic: 't2' })), { state: 'ready' }), ERR_OBJ],
    ['find為帶toJSON之函數', () => Object.assign(() => 1, { toJSON: () => ({ state: 'ready' }) }), ERR_OBJ],
    ['值為他realm之Number物件NaN', () => ({ state: 'ready', timeStart: vm.runInNewContext('new Number(NaN)') }), ERR_VALUE],
    ['陣列', () => [{ state: 'ready' }], ERR_OBJ],
]

//合法值: [說明, 產生條件之函數, 伺服端收到之find, 命中之id]
let LEGAL = [
    ['字串', () => ({ state: 'ready' }), { state: 'ready' }, ['r1', 'r3']],
    ['null', () => ({ timeStart: null }), { timeStart: null }, ['r1']],
    ['多鍵', () => ({ state: 'ready', topic: 't2' }), { state: 'ready', topic: 't2' }, ['r3']],
    ['數字0', () => ({ input: 0 }), { input: 0 }, []],
    ['負小數', () => ({ input: -1.5 }), { input: -1.5 }, []],
    ['布林false', () => ({ input: false }), { input: false }, []],
    ['有效Date(轉ISO字串)', () => ({ timeStart: new Date(0) }), { timeStart: '1970-01-01T00:00:00.000Z' }, []],
    ['String物件', () => ({ id: new String('r2') }), { id: 'r2' }, ['r2']], // eslint-disable-line no-new-wrappers
    ['有限值之Number物件', () => ({ input: new Number(5) }), { input: 5 }, []], // eslint-disable-line no-new-wrappers
    ['toJSON回字串', () => ({ id: { toJSON: () => 'r2' } }), { id: 'r2' }, ['r2']],
    ['toJSON依鍵名回值', () => ({ topic: { toJSON: (k) => (k === 'topic' ? 't2' : undefined) } }), { topic: 't2' }, ['r3']],
    ['帶不可列舉標記屬性之一般物件(如回應式框架之__ob__)', () => Object.defineProperty({ state: 'ready' }, '__ob__', { value: {}, enumerable: false }), { state: 'ready' }, ['r1', 'r3']],
    ['無原型之一般物件', () => Object.assign(Object.create(null), { topic: 't2' }), { topic: 't2' }, ['r3']],
    ['形似二進位標記之字串', () => ({ state: '[BlazeForUint8Array]::0' }), { state: '[BlazeForUint8Array]::0' }, []],
]


describe('api-client-find', function() {
    this.timeout(30000)

    let cl = 'c_client_find'
    let h = null
    let c = null
    let st = null
    let seen = [] //伺服端收到之execute之{ func, input }

    before(async function() {
        h = await startServer(await importServer(), { mongoCl: cl })
        h.wcs.on('execute', (func, input) => {
            seen.push({ func, input })
        })
        c = new WRunqwsClient({ url: `ws://127.0.0.1:${h.port}`, reconnection: false })
        await new Promise((resolve) => c.on('connOpen', resolve))
        st = getStore('mongodb://fake', 'wrunqws_test', cl)
    })

    after(async function() {
        await c.close()
        await h.stop()
    })

    beforeEach(function() {
        st.rows = SEED()
    })


    //sent, 執行fn並回傳{ result, calls }, calls為其間伺服端收到之呼叫;
    //以同一連線之後續呼叫為屏障(同一連線之請求依序抵達), 否定斷言以此為界
    let sent = async (fn) => {
        let n0 = seen.length
        let result = await fn()
        await c.getQueueByID('__barrier__')
        let calls = seen.slice(n0).filter((x) => !(x.func === 'getQueueByID' && x.input.id === '__barrier__'))
        return { result, calls }
    }
    let ids = (rs) => rs.map((r) => r.id).sort()


    for (let func of ['getQueueByMatches', 'delQueueByMatches']) {

        describe(func, function() {

            for (let [label, make, expected] of REWRITTEN) {
                it(`${label}: 回固定詞彙, 不送出、不呼叫資料庫`, async function() {
                    let calls0 = { ...st.calls }

                    let r = await sent(() => c[func](make()))

                    assert.deepStrictEqual(r.result, expected)
                    assert.strictEqual(r.calls.length, 0, '送出呼叫數須為0')
                    assert.strictEqual(st.calls.delAll, calls0.delAll, '不得呼叫刪除')
                    assert.strictEqual(st.calls.select, calls0.select + 1, '只有屏障查詢')
                    assert.deepStrictEqual(ids(st.rows), ['r1', 'r2', 'r3'])
                })
            }

            for (let [label, make, wire, hit] of LEGAL) {
                it(`合法值(${label}): 照送, 命中不變`, async function() {
                    let r = await sent(() => c[func](make()))

                    assert.strictEqual(r.calls.length, 1)
                    assert.deepStrictEqual(r.calls[0].input, { find: wire })
                    if (func === 'getQueueByMatches') {
                        assert.deepStrictEqual(ids(r.result), hit)
                    }
                    else {
                        assert.strictEqual(r.result, 'success')
                        assert.deepStrictEqual(ids(st.rows), ['r1', 'r2', 'r3'].filter((x) => !hit.includes(x)))
                    }
                })
            }

        })

    }


    it('伺服端拒收與用戶端拒收之形狀相同: 皆resolve為僅含err字串之物件', async function() {
        let server = await sent(() => c.delQueueByMatches({ state: { $ne: 'ready' } }))
        let client = await sent(() => c.delQueueByMatches({ state: NaN }))

        assert.strictEqual(server.calls.length, 1)
        assert.strictEqual(client.calls.length, 0)
        for (let r of [server.result, client.result]) {
            assert.deepStrictEqual(Object.keys(r), ['err'])
            assert.ok(r.err.startsWith('invalid find: '), r.err)
        }
    })

    it('檢查與送出同一份快照: 兩次取值不同之存取器, 送出者即檢查者', async function() {
        let n = 0
        let find = {
            state: 'ready',
            get topic() {
                n++
                return n === 1 ? 't2' : undefined
            },
        }

        let r = await sent(() => c.getQueueByMatches(find))

        assert.deepStrictEqual(r.calls.map((x) => x.input), [{ find: { state: 'ready', topic: 't2' } }])
        assert.deepStrictEqual(ids(r.result), ['r3'])
    })

    it('讀取即拋錯之值: 呼叫不同步拋出, 回傳之Promise以固定詞彙reject(同不可序列化者, 不含所拋之內容), 不送出', async function() {
        for (let func of ['getQueueByMatches', 'delQueueByMatches']) {
            let p = null
            let r = await sent(async () => {
                p = c[func]({
                    get id() {
                        throw new Error('boom')
                    },
                })
                return p.then(() => null, (err) => err)
            })

            assert.strictEqual(r.result, 'invalid input: must be serializable', func)
            assert.strictEqual(r.calls.length, 0, func)
        }
    })

    it('值為null者同時命中「欄位為null」與「缺欄位」之資料', async function() {
        st.rows = [{ id: 'n1', topic: 't1', timeStart: null }, { id: 'n2', topic: 't1' }, { id: 'n3', topic: 't1', timeStart: 'x' }]
        assert.deepStrictEqual(ids(await c.getQueueByMatches({ timeStart: null })), ['n1', 'n2'])
        assert.strictEqual(await c.delQueueByMatches({ timeStart: null }), 'success')
        assert.deepStrictEqual(ids(st.rows), ['n3'])
    })

    it('非物件之find(字串、數字、布林、BigInt、null、未給): 回must be a plain object, 送出0次, 資料不變', async function() {
        for (let func of ['getQueueByMatches', 'delQueueByMatches']) {
            for (let find of ['abc', 5, true, 1n, null, undefined]) {
                let r = await sent(() => c[func](find))

                assert.deepStrictEqual(r.result, ERR_OBJ, `${func}(${String(find)})`)
                assert.strictEqual(r.calls.length, 0, `${func}(${String(find)})`)
            }
        }
        assert.deepStrictEqual(ids(st.rows), ['r1', 'r2', 'r3'])
    })

    for (let [label, make] of [
        ['BigInt值', () => ({ input: 1n })],
        ['toJSON拋錯之值', () => ({
            input: {
                toJSON: () => {
                    throw new Error('boom')
                },
            },
        })],
        ['函數帶拋錯之toJSON', () => ({
            input: Object.assign(() => 1, {
                toJSON: () => {
                    throw new Error('boom')
                },
            }),
        })],
        ['toJSON取值器拋錯之值', () => ({
            input: new (class {
                get toJSON() {
                    throw new Error('boom')
                }
            })(),
        })],
    ]) {
        it(`${label}(傳輸層本即不可序列化): 仍以固定詞彙reject, 行為不變`, async function() {
            let r = await sent(() => c.getQueueByMatches(make()).then(() => null, (err) => err))

            assert.strictEqual(r.result, 'invalid input: must be serializable')
            assert.strictEqual(r.calls.length, 0)
        })
    }

})
