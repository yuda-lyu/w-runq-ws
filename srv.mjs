import WRunqwsServer from './src/WRunqwsServer.mjs'
//import WRunqwsServer from './dist/w-runqws-server.umd.js'
//import _ from 'lodash-es'


let opt = {
    mongoUrl: 'mongodb://username:password@127.0.0.1:27017',
    mongoDb: 'wqws',
    mongoCl: 'queues',
    port: 8080,
    //host: '0.0.0.0', //預設只綁定127.0.0.1(只接受本機連線), 需對外服務者明給
    verifyConn: function({ apiType, authorization }) {
        //使用authorization驗證使用者身份, 此處僅示範, 須嚴格回傳true才放行
        return authorization === 'Bearer demo-token'
    },
}

//new
let wo = new WRunqwsServer(opt)

wo.ready.then(function(ok) {
    console.log(ok ? `Server running at: ws://127.0.0.1:${opt.port}` : 'Server failed to start')

    // //pushAll
    // let n = 0
    // setInterval(() => {
    //     n += 1
    //     wo.pushAll(`server: pushAll: hi(${n})`)
    // }, 1000)

})
wo.on('error', function(msg) {
    console.log(`Server[port:${opt.port}]: error`, msg)
})
wo.on('connChange', function(clientIds) {
    console.log(`Server[port:${opt.port}]: now clients: ${clientIds.length}`)
})
wo.on('execute', function(func, input, pm, ctx) {
    console.log(`Server[port:${opt.port}]: execute`, func, input, ctx.clientId)

    // if (func === 'add') {
    //     pm.resolve(input.p1 + input.p2)
    // }

})
wo.on('clientPush', function(data, ctx) {
    console.log(`Server[port:${opt.port}]: clientPush`, ctx.mode, data)
})

let tc1p0=`

//test step1
node srv.mjs

//test step2
node scl-c1p0-cm.mjs

//test step3
node scl-c1p0-pd.mjs

`

let tc2p1=`

//test step1
node srv.mjs

//test step2
node scl-c2p1-cm.mjs

//test step3
node scl-c2p1-pd.mjs

`
