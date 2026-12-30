//訂閱登記表之內部殘留項: 退訂至無人訂閱、連線關閉後, 主題之鍵須自登記表移除(不累積空項)
//規格出處: 規則帳本R2(主題之連線集合清空後, 該主題之鍵一併刪除); 對外行為(是否收到派送)看不出空項殘留, 故於測試內以子類別攔截建構期間之Map取得登記表本身
import assert from 'assert'
import { importServer } from './tools/fakeDbHook.mjs'
import { startServer } from './tools/serverHarness.mjs'


let seq = 0
let t = (name) => {
    seq++
    return `${name}-${seq}`
}

describe('api-sub-registry-table', function() {

    let h = null
    let created = [] //起伺服器期間建立之Map(登記表為其一)

    before(async function() {
        let WRunqwsServer = await importServer()
        let OrigMap = globalThis.Map
        globalThis.Map = class extends OrigMap {
            constructor(...args) {
                super(...args)
                created.push(this)
            }
        }
        try {
            h = await startServer(WRunqwsServer, { mongoCl: 'sub-registry-table' })
        }
        finally {
            globalThis.Map = OrigMap
        }
    })

    after(async function() {
        await h.stop()
    })

    //getTable, 於曾攔截之Map中找出登記表: 以已訂閱之主題為鍵且值為Set者
    let getTable = (topic) => {
        let ms = created.filter((m) => m.has(topic) && m.get(topic) instanceof Set)
        assert.strictEqual(ms.length, 1, '應恰有一個登記表含該主題')
        return ms[0]
    }


    it('控制組: 訂閱後登記表有該主題之鍵, 連線集合之大小為訂閱連線數', async function() {
        let tp = t('control')
        let A = await h.connect()
        let B = await h.connect()
        assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
        assert.strictEqual(getTable(tp).get(tp).size, 1)
        assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
        assert.strictEqual(getTable(tp).get(tp).size, 2)
        assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success') //冪等
        assert.strictEqual(getTable(tp).get(tp).size, 2)
    })

    it('退訂至無人訂閱後, 該主題之鍵自登記表移除; 尚有他人訂閱時鍵保留', async function() {
        let tp = t('unsub-empty')
        let A = await h.connect()
        let B = await h.connect()
        assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
        assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
        let table = getTable(tp)

        await A.exec('unsubTopic', { topic: tp })
        assert.ok(table.has(tp), '尚有B訂閱, 鍵須保留')
        assert.strictEqual(table.get(tp).size, 1)

        await B.exec('unsubTopic', { topic: tp })
        assert.strictEqual(table.has(tp), false, '無人訂閱, 鍵須移除')
    })

    it('退訂他人未訂閱之主題或自己未訂閱之主題, 不改變登記表', async function() {
        let tpA = t('noop-a')
        let tpB = t('noop-b')
        let A = await h.connect()
        let B = await h.connect()
        assert.strictEqual(await A.exec('subTopic', { topic: tpA }), 'success')
        assert.strictEqual(await B.exec('subTopic', { topic: tpB }), 'success')
        let table = getTable(tpA)

        await B.exec('unsubTopic', { topic: tpA }) //B未訂閱tpA
        assert.strictEqual(table.get(tpA).size, 1, 'A之登記不受B退訂影響')
        await A.exec('unsubTopic', { topic: t('never') }) //未訂閱之主題
        assert.strictEqual(table.has(tpA), true)
        assert.strictEqual(table.has(tpB), true)
        assert.strictEqual(table.size >= 2, true)
    })

    it('連線關閉後, 其全部主題之鍵自登記表移除; 他連線仍訂閱者保留', async function() {
        let tp1 = t('close-only-a')
        let tp2 = t('close-shared')
        let A = await h.connect()
        let B = await h.connect()
        assert.strictEqual(await A.exec('subTopic', { topic: tp1 }), 'success')
        assert.strictEqual(await A.exec('subTopic', { topic: tp2 }), 'success')
        assert.strictEqual(await B.exec('subTopic', { topic: tp2 }), 'success')
        let table = getTable(tp1)

        await A.close()
        await h.waitGone(A)

        assert.strictEqual(table.has(tp1), false, '僅A訂閱之主題須移除')
        assert.strictEqual(table.has(tp2), true, 'B仍訂閱之主題須保留')
        assert.strictEqual(table.get(tp2).size, 1)
    })

    it('無效topic之subTopic與unsubTopic回固定錯誤, 且登記表不留任何登記(鍵數不變, 鍵皆為非空字串)', async function() {
        let probe = t('invalid-probe')
        let A = await h.connect()
        assert.strictEqual(await A.exec('subTopic', { topic: probe }), 'success')
        let table = getTable(probe)
        let size0 = table.size
        let invalids = ['', null, 0, 1, true, false, {}, [], ['x'], { $ne: 'x' }]
        for (let v of invalids) {
            for (let func of ['subTopic', 'unsubTopic']) {
                assert.deepStrictEqual(await A.exec(func, { topic: v }), { err: 'invalid topic: must be a non-empty string' }, `${func}(${JSON.stringify(v)})`)
            }
        }
        assert.deepStrictEqual(await A.exec('subTopic', {}), { err: 'invalid topic: must be a non-empty string' }, '缺topic')
        assert.strictEqual(table.size, size0, '無效topic不得新增登記')
        assert.ok([...table.keys()].every((k) => typeof k === 'string' && k !== ''), '登記表之鍵須皆為非空字串')
        assert.strictEqual(table.get(probe).size, 1, '既有登記不受影響')
    })

    it('反覆連線、訂閱、關閉後, 登記表不累積空項', async function() {
        let probe = t('cycle-probe')
        let P = await h.connect()
        assert.strictEqual(await P.exec('subTopic', { topic: probe }), 'success')
        let table = getTable(probe)
        let size0 = table.size

        for (let i = 0; i < 5; i++) {
            let c = await h.connect()
            assert.strictEqual(await c.exec('subTopic', { topic: t('cycle') }), 'success')
            await c.close()
            await h.waitGone(c)
        }
        assert.strictEqual(table.size, size0, '關閉後登記表之鍵數須回到原值')
    })

})
