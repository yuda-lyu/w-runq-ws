//用戶端送出前之檢查: 主題、id、ids、state、find之字串含NUL或孤立代理碼元者, 與output送達後會消失或不可序列化者, 於用戶端回{ err }固定詞彙而不送出, 詞彙同伺服端;
//其餘形態(如非字串)由伺服端拒收; output、input之合法值原樣送達
//規格出處: sgud/rule/rulebook.md R3、R9、R10
import assert from 'assert'
import { importServer, importClient } from './tools/fakeDbHook.mjs'
import { getStore } from './tools/fakeWorm.mjs'
import { startServer } from './tools/serverHarness.mjs'


let ERR_OUTPUT = { err: 'invalid output: must be serializable' }
let ERR_INPUT = 'invalid input: must be serializable'

let BADS = [
    ['NUL', 'a\u0000b'],
    ['孤立高代理', 'a\uD800'],
    ['孤立低代理', '\uDC00a'],
]

//以字串v呼叫各函數: [說明, 錯誤詞彙中之名稱, 用戶端呼叫, 伺服端之函數與輸入]
let SITES = [
    ['pushQueue之topic', 'topic', (c, v) => c.pushQueue(v, 'x'), 'pushQueue', (v) => ({ topic: v, input: 'x' })],
    ['modifyQueue之topic', 'topic', (c, v) => c.modifyQueue(v, 'q1', 'x', 'o', 'finish'), 'modifyQueue', (v) => ({ topic: v, id: 'q1', output: 'o', state: 'finish' })],
    ['modifyQueue之id', 'id', (c, v) => c.modifyQueue('t1', v, 'x', 'o', 'finish'), 'modifyQueue', (v) => ({ topic: 't1', id: v, output: 'o', state: 'finish' })],
    ['modifyQueue之state', 'state', (c, v) => c.modifyQueue('t1', 'q1', 'x', 'o', v), 'modifyQueue', (v) => ({ topic: 't1', id: 'q1', output: 'o', state: v })],
    ['subTopic', 'topic', (c, v) => c.subTopic(v), 'subTopic', (v) => ({ topic: v })],
    ['unsubTopic', 'topic', (c, v) => c.unsubTopic(v), 'unsubTopic', (v) => ({ topic: v })],
    ['getQueueByTopic', 'topic', (c, v) => c.getQueueByTopic(v), 'getQueueByTopic', (v) => ({ topic: v })],
    ['delQueueByTopic', 'topic', (c, v) => c.delQueueByTopic(v), 'delQueueByTopic', (v) => ({ topic: v })],
    ['getQueueByID', 'id', (c, v) => c.getQueueByID(v), 'getQueueByID', (v) => ({ id: v })],
    ['delQueueByID', 'id', (c, v) => c.delQueueByID(v), 'delQueueByID', (v) => ({ id: v })],
    ['getQueueByIDs', 'ids', (c, v) => c.getQueueByIDs(['q1', v]), 'getQueueByIDs', (v) => ({ ids: ['q1', v] })],
    ['delQueueByIDs', 'ids', (c, v) => c.delQueueByIDs(['q1', v]), 'delQueueByIDs', (v) => ({ ids: ['q1', v] })],
    ['getQueueByMatches', 'find', (c, v) => c.getQueueByMatches({ topic: 't1', input: v }), 'getQueueByMatches', (v) => ({ find: { topic: 't1', input: v } })],
    ['delQueueByMatches', 'find', (c, v) => c.delQueueByMatches({ topic: 't1', input: v }), 'delQueueByMatches', (v) => ({ find: { topic: 't1', input: v } })],
]
let errOf = (name) => {
    return { err: name === 'find' ? 'invalid find: values must not contain NUL or lone surrogates' : `invalid ${name}: must not contain NUL or lone surrogates` }
}


describe('api-client-input', function() {
    this.timeout(30000)

    let cl = 'c_client_input'
    let h = null
    let c = null
    let st = null
    let seen = [] //伺服端收到之execute

    before(async function() {
        h = await startServer(await importServer(), { mongoCl: cl })
        h.wcs.on('execute', (func, input) => {
            seen.push({ func, input })
        })
        c = new (await importClient())({ url: `ws://127.0.0.1:${h.port}`, reconnection: false })
        await new Promise((resolve) => c.on('connOpen', resolve))
        st = getStore('mongodb://fake', 'wrunqws_test', cl)
    })

    after(async function() {
        await c.close()
        await h.stop()
    })

    beforeEach(function() {
        st.rows = [{ topic: 't1', id: 'q1', input: 'in1', output: 'old', state: 'ready' }]
    })


    //sent, 執行fn並回傳{ result, calls }, calls為其間伺服端收到之呼叫; 以同一連線之後續呼叫為屏障
    let sent = async (fn) => {
        let n0 = seen.length
        let result = await fn()
        await c.getQueueByID('__barrier__')
        return { result, calls: seen.slice(n0).filter((x) => x.input?.id !== '__barrier__') }
    }

    //settle, 取得Promise之落定
    let settle = (p) => p.then((v) => ({ v }), (e) => ({ e }))


    describe('字串含NUL或孤立代理碼元', function() {

        for (let [label, name, call, func, mk] of SITES) {
            it(`${label}: 回固定詞彙, 送出0次; 直接送達伺服端者得同一詞彙`, async function() {
                let before = JSON.stringify(st.rows)
                for (let [kind, v] of BADS) {
                    let r = await sent(() => call(c, v))
                    assert.deepStrictEqual(r.result, errOf(name), kind)
                    assert.strictEqual(r.calls.length, 0, kind)
                    assert.deepStrictEqual(await c.execute(func, mk(v)), errOf(name), `${kind}: 伺服端`)
                }
                assert.strictEqual(JSON.stringify(st.rows), before)
            })
        }

        it('find之值為物件而其toJSON回含NUL之字串者, 依送達值拒收', async function() {
            let r = await sent(() => c.getQueueByMatches({ topic: { toJSON: () => 'a\u0000b' } }))
            assert.deepStrictEqual(r.result, errOf('find'))
            assert.strictEqual(r.calls.length, 0)
        })

        it('input、output之內容含NUL者照送並可讀回, 不受條件字串之檢查', async function() {
            assert.strictEqual(await c.modifyQueue('t1', 'q1', 'in\u0000', { a: 'o\u0000' }, 'finish'), 'success')
            assert.strictEqual(await c.pushQueue('t1', { b: 'i\u0000' }), 'success')
            let rs = await c.getQueueByTopic('t1')
            assert.deepStrictEqual(rs.map((r) => [r.input, r.output]), [['in1', { a: 'o\u0000' }], [{ b: 'i\u0000' }, null]])
        })

    })


    describe('非字串者由伺服端拒收', function() {

        for (let [label, call, err] of [
            ['topic為數字', () => c.subTopic(5), 'invalid topic: must be a non-empty string'],
            ['topic未給', () => c.getQueueByTopic(), 'invalid topic: must be a non-empty string'],
            ['id為物件', () => c.getQueueByID({ a: 1 }), 'invalid id: must be a non-empty string'],
            ['ids非陣列', () => c.getQueueByIDs('q1'), 'invalid ids: must be an array of non-empty strings'],
            ['ids之元素為null', () => c.getQueueByIDs([null]), 'invalid ids: must be an array of non-empty strings'],
            ['state未給', () => c.modifyQueue('t1', 'q1', 'x', 'o'), 'invalid state: must be a non-empty string'],
            ['state為空字串', () => c.modifyQueue('t1', 'q1', 'x', 'o', ''), 'invalid state: must be a non-empty string'],
        ]) {
            it(`${label}: 送出1次, 回伺服端之固定詞彙`, async function() {
                let r = await sent(call)
                assert.deepStrictEqual(r.result, { err })
                assert.strictEqual(r.calls.length, 1)
            })
        }

    })


    describe('modifyQueue之output', function() {

        it('未給(undefined)者寫入null', async function() {
            assert.strictEqual(await c.modifyQueue('t1', 'q1', undefined, undefined, 'finish'), 'success')
            assert.deepStrictEqual([st.rows[0].output, st.rows[0].state], [null, 'finish'])
        })

        for (let [label, mk, want] of [
            ['null', () => null, null],
            ['0', () => 0, 0],
            ['false', () => false, false],
            ['空字串', () => '', ''],
            ['巢狀物件', () => ({ a: [1, { b: null }] }), { a: [1, { b: null }] }],
            ['有效Date(轉ISO字串)', () => new Date(0), '1970-01-01T00:00:00.000Z'],
            ['toJSON回字串者', () => ({ toJSON: () => 'x' }), 'x'],
            ['帶toJSON之函數', () => Object.assign(() => 1, { toJSON: (k) => k }), 'output'],
            ['內含函數之物件(該鍵不送達)', () => ({ a: 1, f: () => 1 }), { a: 1 }],
        ]) {
            it(`${label}: 可送達者照寫`, async function() {
                assert.strictEqual(await c.modifyQueue('t1', 'q1', 'x', mk(), 'finish'), 'success')
                assert.deepStrictEqual(st.rows[0].output, want)
            })
        }

        it('Uint8Array: 原樣送達(以長度與內容核對)', async function() {
            assert.strictEqual(await c.modifyQueue('t1', 'q1', 'x', new Uint8Array([1, 0, 255]), 'finish'), 'success')
            assert.strictEqual(Buffer.from(st.rows[0].output).toString('hex'), '0100ff')
        })

        for (let [label, mk] of [
            ['函數', () => () => 1],
            ['Symbol', () => Symbol('x')],
            ['toJSON回undefined', () => ({ toJSON: () => undefined })],
            ['toJSON回函數', () => ({ toJSON: () => () => 1 })],
            ['toJSON拋錯', () => ({
                toJSON: () => {
                    throw new Error('boom')
                },
            })],
            ['toJSON只對鍵名output拋錯', () => ({
                toJSON: (k) => {
                    if (k === 'output') {
                        throw new Error('boom')
                    }
                    return 1
                },
            })],
            ['讀取即拋錯', () => ({
                get a() {
                    throw new Error('boom')
                },
            })],
            ['BigInt', () => 1n],
            ['內含BigInt之物件', () => ({ a: [1n] })],
            ['循環參照', () => {
                let o = {}
                o.self = o
                return o
            }],
        ]) {
            it(`${label}: 回invalid output固定詞彙, 送出0次, 不寫入`, async function() {
                let r = await sent(() => settle(c.modifyQueue('t1', 'q1', 'x', mk(), 'finish')))
                assert.deepStrictEqual(r.result, { v: ERR_OUTPUT })
                assert.strictEqual(r.calls.length, 0)
                assert.deepStrictEqual([st.rows[0].output, st.rows[0].state], ['old', 'ready'])
            })
        }

    })


    describe('pushQueue之input', function() {

        it('未給(undefined)與null者寫入null', async function() {
            for (let v of [undefined, null]) {
                assert.strictEqual(await c.pushQueue('tn', v), 'success')
            }
            assert.deepStrictEqual((await c.getQueueByTopic('tn')).map((r) => r.input), [null, null])
            await c.delQueueByTopic('tn')
        })

        it('內層之函數、Symbol、undefined之鍵消失, 其餘照送', async function() {
            assert.strictEqual(await c.pushQueue('tn', { a: 1, f: () => 1, s: Symbol('s'), u: undefined }), 'success')
            assert.deepStrictEqual((await c.getQueueByTopic('tn')).map((r) => r.input), [{ a: 1 }])
            await c.delQueueByTopic('tn')
        })

        it('toJSON以鍵名input呼叫, 回傳可送達之值者照送', async function() {
            assert.strictEqual(await c.pushQueue('tn', { toJSON: (k) => (k === 'input' ? 'ok' : undefined) }), 'success')
            assert.deepStrictEqual((await c.getQueueByTopic('tn')).map((r) => r.input), ['ok'])
            await c.delQueueByTopic('tn')
        })

    })


    describe('無從取得快照或不可序列化之其他輸入', function() {

        let boom = () => ({
            get a() {
                throw new Error('boom')
            },
        })

        for (let [label, call] of [
            ['pushQueue之input不可序列化', () => c.pushQueue('t1', 1n)],
            ['pushQueue之input讀取即拋錯', () => c.pushQueue('t1', boom())],
            ['pushQueue之input為函數(送達後消失)', () => c.pushQueue('t1', () => 1)],
            ['pushQueue之input為Symbol(送達後消失)', () => c.pushQueue('t1', Symbol('s'))],
            ['pushQueue之input之toJSON回undefined(送達後消失)', () => c.pushQueue('t1', { toJSON: () => undefined })],
            ['pushQueue之input之toJSON拋錯', () => c.pushQueue('t1', {
                toJSON: () => {
                    throw new Error('boom')
                },
            })],
            ['pushQueue之option讀取即拋錯', () => c.pushQueue('t1', 'x', boom())],
            ['modifyQueue之input不可序列化(output合法)', () => c.modifyQueue('t1', 'q1', 1n, 'o', 'finish')],
        ]) {
            it(`${label}: 不同步拋出, 以固定詞彙reject, 送出0次`, async function() {
                let p = null
                let r = await sent(() => {
                    p = call()
                    return settle(p)
                })
                assert.ok(p instanceof Promise)
                assert.deepStrictEqual(r.result, { e: ERR_INPUT })
                assert.strictEqual(r.calls.length, 0)
            })
        }

    })


    it('大量失敗之後仍可照常送出(送出名額不因拒收而耗用)', async function() {
        let rs = await Promise.all(Array.from({ length: 40 }, (v, i) => settle(i % 2 === 0 ? c.subTopic('a\u0000') : c.pushQueue('t1', 1n))))
        assert.deepStrictEqual([rs.filter((r) => r.v).length, rs.filter((r) => r.e === ERR_INPUT).length], [20, 20])
        assert.strictEqual((await c.getQueueByID('q1')).length, 1)
    })

})
