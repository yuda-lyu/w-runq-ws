import WRunqwsClient from './src/WRunqwsClient.mjs'
//import WRunqwsClient from './dist/w-runqws-client.umd.js'

//client: Producer

let opt = {
    url: 'ws://127.0.0.1:8080',
    getToken: () => 'demo-token', //伺服器以verifyConn驗證身分時給
    //takeNumLimit: 0, //no restrictions required for producer
}

let missionTopic = 'parser|texts'

//new
let wo = new WRunqwsClient(opt)

wo.on('connOpen', function() {
    console.log('client nodejs[port:8080]: connOpen')

    //subTopic
    wo.subTopic(missionTopic)
        .catch(function(err) {
            console.log('client nodejs[port:8080]: subTopic failed', err)
        })

    function addMission(n) {

        //input
        let input = '#' + n

        //option
        let option = {}

        //pushQueue
        wo.pushQueue(missionTopic, input, option)
            .catch(function(err) {
                console.log('client nodejs[port:8080]: pushQueue failed', err)
            })

    }

    //mission
    let n = 0
    let t = setInterval(function() {
        n += 1
        addMission(n)
        if (n === 10) {
            clearInterval(t)
        }
    }, 20)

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
wo.on('queueChange', function(topic, id, input, output, state) {
    //console.log('client nodejs[port:8080]: queueChange', topic, id, input, output, state)
})
