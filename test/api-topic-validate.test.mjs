//topic須為非空字串: subTopic、unsubTopic、pushQueue、modifyQueue、getQueueByTopic、delQueueByTopic收到無效topic回固定詞彙之{ err }(不回顯值),不查詢、不寫入、不登記
//規格出處: sgud/rule/rulebook.md R3(固定詞彙、不回顯輸入值、預設拒絕)
import assert from 'assert'
import { importServer } from './tools/fakeDbHook.mjs'
import { startServer } from './tools/serverHarness.mjs'
import { getStore } from './tools/fakeWorm.mjs'


let ERR = { err: 'invalid topic: must be a non-empty string' }
let FUNCS = ['pushQueue', 'modifyQueue', 'subTopic', 'unsubTopic', 'getQueueByTopic', 'delQueueByTopic']
let SENT = 'VALUE-SENTINEL-9035'

//各種無效之topic(經JSON傳輸後之形態); undefined以省略topic鍵表示
let INVALIDS = [
    ['缺topic', undefined],
    ['null', null],
    ['空字串', ''],
    ['數字0', 0],
    ['數字1', 1],
    ['NaN(JSON為null)', NaN],
    ['true', true],
    ['false', false],
    ['空物件', {}],
    ['空陣列', []],
    ['字串陣列', [SENT]],
    ['含運算子之物件', { $ne: SENT }],
    ['巢狀物件', { a: { b: SENT } }],
    ['以字串為值之物件', { topic: SENT }],
]


describe('api-topic-validate', function() {

    let h = null
    let st = null
    let C = null

    before(async function() {
        let WRunqwsServer = await importServer()
        h = await startServer(WRunqwsServer, { mongoCl: 'topic-validate' })
        st = getStore('mongodb://fake', 'wrunqws_test', 'topic-validate')
        C = await h.connect()
    })

    after(async function() {
        await h.stop()
    })


    //mkInput, 依函數組輸入(含其他必要欄位, 使唯一之無效處為topic)
    let mkInput = (func, topic) => {
        let input = { id: 'some-id', input: 'in', output: 'out', state: 'finish', option: {} }
        if (topic !== undefined) {
            input.topic = topic
        }
        return input
    }


    for (let func of FUNCS) {

        for (let [label, topic] of INVALIDS) {

            it(`${func}: topic為${label}回固定詞彙之{ err },不含輸入值,不寫入、不登記`, async function() {
                let before = { ...st.calls }
                let nErr = h.errors.length

                let r = await C.exec(func, mkInput(func, topic))

                assert.deepStrictEqual(r, ERR)
                assert.ok(JSON.stringify(r).indexOf(SENT) < 0, '回應不得回顯輸入值')
                assert.deepStrictEqual(st.calls, before, '不得呼叫資料庫')
                assert.strictEqual(h.errors.length, nErr, '不得產生error事件')
            })

        }

    }

    for (let func of FUNCS) {

        for (let [label, input] of [['input為null', null], ['input為字串', 'str'], ['input為陣列', [1, 2]], ['缺input', undefined]]) {

            it(`${func}: ${label}(整個輸入非物件)視為缺topic,回固定詞彙之{ err }`, async function() {
                let before = { ...st.calls }

                let r = await C.exec(func, input)

                assert.deepStrictEqual(r, ERR)
                assert.deepStrictEqual(st.calls, before)
            })

        }

    }


    it('無效topic之訂閱與退訂不影響既有訂閱', async function() {
        let tp = 'valid-keep'
        let B = await h.connect()
        assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')

        for (let [, topic] of INVALIDS) {
            assert.deepStrictEqual(await B.exec('subTopic', mkInput('subTopic', topic)), ERR)
            assert.deepStrictEqual(await B.exec('unsubTopic', mkInput('unsubTopic', topic)), ERR)
        }

        assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'kept' }), 'success')
        await h.flush(C, [B])
        assert.strictEqual(B.deliveries.filter((d) => d && d.topic === tp).length, 1)
    })

    it('無效topic之pushQueue不派送給任何主題之訂閱者(含空字串主題)', async function() {
        let B = await h.connect()
        assert.strictEqual(await B.exec('subTopic', { topic: 'valid-other' }), 'success')
        let before = { ...st.calls }

        for (let [, topic] of INVALIDS) {
            assert.deepStrictEqual(await C.exec('pushQueue', mkInput('pushQueue', topic)), ERR)
        }
        assert.strictEqual(st.calls.insert, before.insert, '無效topic不得寫入')

        await h.flush(C, [B])
        assert.deepStrictEqual(B.deliveries.filter((d) => !(d && d.input === 'flush')), [], '除哨兵外不得收到任何派送')
    })

    it('modifyQueue: topic無效時不呼叫save(即使id有效)', async function() {
        let before = st.calls.save
        let r = await C.exec('modifyQueue', { topic: 5, id: 'valid-id', input: 'a', output: 'b', state: 'finish' })
        assert.deepStrictEqual(r, ERR)
        assert.strictEqual(st.calls.save, before)
    })

    it('delQueueByTopic: topic無效時不呼叫delAll,不刪除任何資料', async function() {
        assert.strictEqual(await C.exec('pushQueue', { topic: 'to-keep', input: 'k' }), 'success')
        let n0 = st.rows.length
        let before = st.calls.delAll

        for (let [, topic] of INVALIDS) {
            assert.deepStrictEqual(await C.exec('delQueueByTopic', mkInput('delQueueByTopic', topic)), ERR)
        }

        assert.strictEqual(st.calls.delAll, before)
        assert.strictEqual(st.rows.length, n0)
    })


    it('有效topic不受檢查影響: 各種非空字串(含空白、特殊字元、中文、超長)皆可訂閱、推佇列與刪除', async function() {
        let topics = [' ', 'a b', 'x|y|z', '中文主題', 'a'.repeat(5000), '{"a":1}', 'a.b.c', '$ne', 'emoji-😀']
        let B = await h.connect()
        for (let tp of topics) {
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'v' }), 'success')
            await h.flush(C, [B])
            assert.strictEqual(B.deliveries.filter((d) => d && d.topic === tp).length, 1, `topic=${tp.slice(0, 10)}`)
            assert.deepStrictEqual((await C.exec('getQueueByTopic', { topic: tp })).map((r) => r.topic), [tp])
            assert.strictEqual(await B.exec('unsubTopic', { topic: tp }), 'success')
            assert.strictEqual(await C.exec('delQueueByTopic', { topic: tp }), 'success')
        }
    })

    it('僅需topic之六個函數受topic檢查: 其他函數不因缺topic而被擋(行為不變)', async function() {
        assert.deepStrictEqual(await C.exec('getQueueByID', { id: 'none' }), [])
        assert.strictEqual(await C.exec('delQueueByID', { id: 'none' }), 'success')
        assert.deepStrictEqual(await C.exec('getQueueByIDs', { ids: ['none'] }), [[]])
        assert.strictEqual(await C.exec('delQueueByIDs', { ids: ['none'] }), 'success')
        assert.deepStrictEqual(await C.exec('getQueueByMatches', { find: { id: 'none' } }), [])
        assert.strictEqual(await C.exec('delQueueByMatches', { find: { id: 'none' } }), 'success')
    })

    it('topic有效而id缺少時modifyQueue回id之固定詞彙(R9)', async function() {
        assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 'valid', input: 'a' }), { err: 'invalid id: must be a non-empty string' })
    })

})
