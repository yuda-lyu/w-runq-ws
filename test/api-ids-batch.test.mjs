//getQueueByIDs、delQueueByIDs: 以每批至多500個id依序查詢、刪除, 同時只有一個資料庫操作; 回傳依ids逐一對應(重複之id亦同); 任一批失敗即停止並回固定詞彙
//規格出處: sgud/rule/rulebook.md R9、R11、R15
import assert from 'assert'
import { importServer } from './tools/fakeDbHook.mjs'
import { getStore } from './tools/fakeWorm.mjs'
import { startServer } from './tools/serverHarness.mjs'


let BATCH = 500


describe('api-ids-batch', function() {
    this.timeout(30000)

    let cl = 'c_ids_batch'
    let h = null
    let C = null
    let st = null

    before(async function() {
        h = await startServer(await importServer(), { mongoCl: cl })
        C = await h.connect()
        st = getStore('mongodb://fake', 'wrunqws_test', cl)
    })

    after(async function() {
        await h.stop()
    })

    beforeEach(function() {
        st.rows = []
        st.failNext = {}
        st.resultNext = {}
        st.onOp = null
        h.errors.length = 0
    })


    let mkIds = (n) => Array.from({ length: n }, (v, i) => `q${i}`)
    let seed = (ids) => {
        st.rows = ids.map((id) => ({ topic: 't1', id, input: `in-${id}`, output: null, state: 'ready' }))
    }

    //watch, 記錄期間各次資料庫操作之條件與同時進行數
    let watch = () => {
        let r = { finds: [], now: 0, max: 0 }
        st.onOp = async (find) => {
            r.finds.push(find)
            r.now++
            r.max = Math.max(r.max, r.now)
            await new Promise(setImmediate)
            r.now--
        }
        return r
    }


    for (let func of ['getQueueByIDs', 'delQueueByIDs']) {

        for (let [n, sizes] of [
            [0, []],
            [1, [1]],
            [BATCH, [BATCH]],
            [BATCH + 1, [BATCH, 1]],
            [BATCH * 2 + 100, [BATCH, BATCH, 100]],
        ]) {
            it(`${func}: ${n}個id分為${sizes.length}次資料庫操作, 同時只有一個, 結果完整`, async function() {
                let ids = mkIds(n)
                seed([...ids, 'other'])
                let w = watch()

                let r = await C.exec(func, { ids })

                assert.deepStrictEqual(w.finds.map((f) => Object.keys(f)), sizes.map(() => ['id']))
                assert.deepStrictEqual(w.finds.map((f) => f.id.$in.length), sizes)
                assert.strictEqual(w.max, n === 0 ? 0 : 1)
                if (func === 'getQueueByIDs') {
                    assert.strictEqual(r.length, n)
                    assert.ok(r.every((l, i) => l.length === 1 && l[0].id === ids[i]), '依ids之次序逐一對應')
                    assert.strictEqual(st.rows.length, n + 1)
                }
                else {
                    assert.strictEqual(r, 'success')
                    assert.deepStrictEqual(st.rows.map((x) => x.id), ['other'])
                }
            })
        }

        it(`${func}: 重複之id只查詢或刪除一次`, async function() {
            seed(['a', 'b'])
            let w = watch()
            await C.exec(func, { ids: ['b', 'a', 'b', 'b', 'a'] })
            assert.deepStrictEqual(w.finds, [{ id: { $in: ['b', 'a'] } }])
        })

    }

    it('getQueueByIDs: 次序與ids相同, 重複之id各得相同結果, 查無者為空陣列, 跨批亦同', async function() {
        let ids = ['none1', ...mkIds(BATCH), 'q3', 'none2', 'q0', 'z', 'z']
        seed([...mkIds(BATCH).reverse(), 'z'])

        let r = await C.exec('getQueueByIDs', { ids })

        assert.strictEqual(r.length, ids.length)
        assert.ok(r.every((l, i) => (ids[i].startsWith('none') ? l.length === 0 : l.length === 1 && l[0].id === ids[i] && l[0].input === `in-${ids[i]}`)))
    })

    it('getQueueByIDs: 同一id有多筆者全數列於該位置', async function() {
        seed(['a', 'b', 'a'])
        let r = await C.exec('getQueueByIDs', { ids: ['b', 'a'] })
        assert.deepStrictEqual(r.map((l) => l.map((x) => x.id)), [['b'], ['a', 'a']])
    })

    it('getQueueByIDs: 與物件成員同名之id為一般id', async function() {
        let ids = ['__proto__', 'constructor', 'toString', 'hasOwnProperty']
        seed(['constructor'])
        assert.deepStrictEqual((await C.exec('getQueueByIDs', { ids })).map((l) => l.length), [0, 1, 0, 0])
    })

    for (let [label, inject] of [
        ['結果為ok:0', () => {
            st.resultNext.delAll = [undefined, { n: 0, nDeleted: 0, ok: 0 }]
        }],
        ['以例外回報', () => {
            let n = 0
            st.onOp = async () => {
                n++
                if (n === 2) {
                    throw new Error('db down')
                }
            }
        }],
    ]) {
        it(`delQueueByIDs: 第2批${label}時回can not delete queue by ids, 第1批已刪, 第3批不執行`, async function() {
            let ids = mkIds(BATCH * 3)
            seed(ids)
            let n0 = st.calls.delAll
            inject()

            assert.deepStrictEqual(await C.exec('delQueueByIDs', { ids }), { err: 'can not delete queue by ids' })

            assert.strictEqual(st.calls.delAll - n0, 2)
            assert.strictEqual(st.rows.length, BATCH * 2)
            assert.ok(st.rows.every((x) => ids.indexOf(x.id) >= BATCH))
        })
    }

    it('getQueueByIDs: 第2批失敗時回can not get queue by ids(不回部分結果), 其後各批不執行', async function() {
        let ids = mkIds(BATCH * 3)
        seed(ids)
        let n0 = st.calls.select
        let n = 0
        st.onOp = async () => {
            n++
            if (n === 2) {
                throw new Error('db down')
            }
        }

        assert.deepStrictEqual(await C.exec('getQueueByIDs', { ids }), { err: 'can not get queue by ids' })
        assert.strictEqual(st.calls.select - n0, 2)
    })

})
