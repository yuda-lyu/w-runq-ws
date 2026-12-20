//真實資料庫之端對端: 測試自建MongoDB容器(docker, 名稱w-runq-ws-test-開頭, 測完移除), 真WRunqwsServer與真WRunqwsClient之完整流程
//推佇列 -> 多個訂閱者收到 -> 一方退訂後只有另一方收到 -> 改佇列 -> 派送並寫入資料庫; 流程在子行程(tools/mongoFlowChild.mjs)執行, 本檔斷言其輸出
//規格出處: sgud/rule/rulebook.md R1~R3、R5(以真資料庫驗證假資料庫測試所涵蓋之路徑)
import assert from 'assert'
import { spawn } from 'child_process'
import path from 'path'
import { startContainer, stopContainer } from './tools/mongoContainer.mjs'


let ctName = `w-runq-ws-test-mongo-${process.pid}`


describe('api-mongo-flow', function() {

    let out = null

    before(async function() {
        this.timeout(300000)

        let { url } = await startContainer(ctName)

        //child
        let child = path.resolve(import.meta.dirname, 'tools', 'mongoFlowChild.mjs')
        let lines = ''
        let code = await new Promise((resolve, reject) => {
            let p = spawn(process.execPath, [child], {
                windowsHide: true,
                stdio: ['ignore', 'pipe', 'pipe'],
                env: { ...process.env, RQ_MONGO_URL: url, RQ_FLOW_ID: String(process.pid) },
            })
            let timer = setTimeout(() => {
                p.kill()
                reject(new Error('child timeout'))
            }, 150000)
            p.stdout.on('data', (d) => {
                lines += d
            })
            p.stderr.on('data', (d) => {
                lines += d
            })
            p.on('close', (c) => {
                clearTimeout(timer)
                resolve(c)
            })
        })

        //子行程崩潰時最後一行為Node版本等非JSON文字, 失敗訊息須帶其輸出尾段(含堆疊)供診斷
        let last = lines.split(/\r?\n/).filter((s) => s.trim() !== '').pop()
        try {
            out = JSON.parse(last)
        }
        catch (err) {
            throw new Error(`child output is not JSON(exit code ${code}), tail: ${lines.slice(-3000)}`)
        }
        assert.strictEqual(code, 0, `child exit code, output: ${last.slice(0, 500)}`)
    })

    after(async function() {
        this.timeout(60000)
        await stopContainer(ctName)
    })


    it('流程完成', function() {
        assert.strictEqual(out.ok, true)
    })

    it('兩個訂閱者皆訂閱成功,推佇列成功,兩者皆收到第1筆(狀態ready)', function() {
        let t = out.trace
        assert.deepStrictEqual(t.sub, ['success', 'success', 'success'])
        assert.strictEqual(t.push1, 'success')
        let e1 = t.sub1Events.filter((e) => e.topic === 'job-topic')
        let e2 = t.sub2Events.filter((e) => e.topic === 'job-topic')
        assert.strictEqual(e1[0].input, 'job-1')
        assert.strictEqual(e1[0].state, 'ready')
        assert.strictEqual(e2[0].input, 'job-1')
        assert.strictEqual(e2[0].state, 'ready')
        assert.strictEqual(e1[0].id, e2[0].id)
    })

    it('sub1退訂後只有sub2收到第2筆,sub1不再收到(R2)', function() {
        let t = out.trace
        assert.strictEqual(t.unsub1, 'success')
        assert.strictEqual(t.push2, 'success')
        assert.deepStrictEqual(t.sub1Events.filter((e) => e.topic === 'job-topic').map((e) => e.input), ['job-1'])
        assert.deepStrictEqual(t.sub2Events.filter((e) => e.topic === 'job-topic').map((e) => `${e.input}:${e.state}`), ['job-1:ready', 'job-2:ready', 'job-2:finish'])
    })

    it('modifyQueue寫入資料庫並派送給仍訂閱者', function() {
        let t = out.trace
        assert.strictEqual(t.modify, 'success')
        assert.deepStrictEqual(t.rowAfterModify.map((r) => `${r.topic}:${r.state}:${r.output}`), ['job-topic:finish:done'])
        assert.strictEqual(t.rowCountByTopic, 2)
    })

    it('無效topic回{ err },不寫入、不影響其他連線,伺服器無error事件', function() {
        let t = out.trace
        let ERR = { err: 'invalid topic: must be a non-empty string' }
        assert.deepStrictEqual(t.invalid, [ERR, ERR, ERR, ERR])
        assert.strictEqual(t.rowCountAfterInvalid, 2)
        assert.deepStrictEqual(t.serverErrors, [])
        assert.strictEqual(t.delByTopic, 'success')
    })

})
