//測試自行創建docker容器供MongoDB服務, 測試結束即銷毀(容器名以w-runq-ws-test-開頭), 故僅需環境已安裝docker與mongo:8映像
//以陣列傳參不經shell; 移除一律docker rm -f -v(連同映像宣告之匿名volume); 只操作本測試自建之容器
import net from 'net'
import mongodb from 'mongodb'
import { execFile } from 'child_process'
import { promisify } from 'util'


let execFileAsync = promisify(execFile)

let IMAGE = 'mongo:8'


let delay = (ms) => {
    return new Promise((resolve) => {
        setTimeout(resolve, ms)
    })
}

//getFreePort, 由作業系統配發空閒埠
let getFreePort = () => {
    return new Promise((resolve, reject) => {
        let srv = net.createServer()
        srv.on('error', reject)
        srv.listen(0, '127.0.0.1', () => {
            let port = srv.address().port
            srv.close(() => {
                resolve(port)
            })
        })
    })
}

let docker = (args) => {
    return execFileAsync('docker', args, { windowsHide: true })
}

//probeReady, 以mongodb驅動直連對外埠試跑ping(不用容器內mongosh: 映像初始化期間會先啟動只監聽unix socket之臨時服務)
let probeReady = async (port) => {
    let client = new mongodb.MongoClient(`mongodb://127.0.0.1:${port}`, { serverSelectionTimeoutMS: 2000 })
    let ok = false
    try {
        await client.db('admin').command({ ping: 1 })
        ok = true
    }
    catch (err) {
        ok = false
    }
    finally {
        await client.close().catch(() => {})
    }
    return ok
}


/**
 * 起容器
 *
 * @param {String} name 輸入容器名稱, 須以w-runq-ws-test-開頭
 * @returns {Promise} resolve為{ url, port }
 */
async function startContainer(name) {

    if (!name.startsWith('w-runq-ws-test-')) {
        throw new Error('container name must start with w-runq-ws-test-')
    }

    //check docker
    await docker(['version', '--format', '{{.Server.Version}}'])
        .catch(() => {
            throw new Error('docker is required for the mongodb test')
        })

    //清除前次殘留之同名容器
    await docker(['rm', '-f', '-v', name]).catch(() => {})

    //run, 埠被占用時改取新埠重試
    let port = null
    let nTry = 10
    for (let i = 0; i < nTry; i++) {
        port = await getFreePort()
        let err = null
        await docker(['run', '-d', '--rm', '--name', name, '-p', `127.0.0.1:${port}:27017`, IMAGE])
            .catch((e) => {
                err = e
            })
        if (err === null) {
            break
        }
        let msg = `${err.stderr || ''}${err.message || ''}`
        let isPortBusy = msg.indexOf('address already in use') >= 0 || msg.indexOf('port is already allocated') >= 0
        if (!isPortBusy || i === nTry - 1) {
            throw err
        }
        await docker(['rm', '-f', '-v', name]).catch(() => {})
    }

    //waitReady
    for (let i = 0; i < 90; i++) {
        if (await probeReady(port)) {
            return { url: `mongodb://127.0.0.1:${port}`, port }
        }
        await delay(1000)
    }
    throw new Error('mongodb container start timeout')
}


//stopContainer, 銷毀容器並回驗已不存在
async function stopContainer(name) {
    await docker(['rm', '-f', '-v', name]).catch(() => {})
    let r = await docker(['ps', '-a', '--filter', `name=^${name}$`, '--format', '{{.Names}}']).catch(() => ({ stdout: '' }))
    if (String(r.stdout).trim() !== '') {
        throw new Error(`container ${name} still exists`)
    }
}


export { startContainer, stopContainer, probeReady }
