import WRunqwsClient from './src/WRunqwsClient.mjs'
//import WRunqwsClient from './dist/w-runqws-client.umd.js'

//client: Consumer

let opt = {
    url: 'ws://127.0.0.1:8080',
    getToken: () => 'demo-token', //伺服器以verifyConn驗證身分時給
    takeNumLimit: 1, //0 for non-blocking, 1~n for blocking and need to call cb() in queueChange
}

let missionTopic = 'parser|texts'

//new
let wo = new WRunqwsClient(opt)

wo.on('connOpen', function() {
    console.log('client nodejs[port:8080]: connOpen')

    // //delQueueByTopic
    // wo.delQueueByTopic(missionTopic)
    //     .then(function(msg) {
    //         console.log('delQueueByTopic', msg)
    //     })

    //subTopic, 重連後為新連線, 故於每次connOpen訂閱
    wo.subTopic(missionTopic)
        .catch(function(err) {
            console.log('client nodejs[port:8080]: subTopic failed', err)
        })

})
wo.on('connClose', function(reason) {
    console.log('client nodejs[port:8080]: connClose', reason)
})
wo.on('error', function(msg) {
    console.log('client nodejs[port:8080]: error', msg)
})
wo.on('connReconnect', function() {
    console.log('client nodejs[port:8080]: connReconnect')
})
wo.on('serverPush', function(data, ctx) {
    //console.log('client nodejs[port:8080]: serverPush', ctx.mode, data)
})
wo.on('queueChange', function(topic, id, input, output, state, cb) {
    //console.log('client nodejs[port:8080]: queueChange', topic, id, input, output, state, cb)

    //ready queue
    if (topic === missionTopic && state === 'ready') {
        console.log('queueChange', input, output, state)

        setTimeout(function() {

            //output
            output = 'done(' + input.replace('#', '') + ')'

            //state
            state = 'finish'

            //modifyQueue
            wo.modifyQueue(topic, id, input, output, state)
                .catch(function(err) {
                    console.log('client nodejs[port:8080]: modifyQueue failed', err)
                })

            //cb
            console.log('queueChange done', input, output, state)
            cb()

        }, 1000)

    }
    else {

        //cb
        //console.log('queueChange skip', input, output, state)
        cb()

    }

})
