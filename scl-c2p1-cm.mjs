import WRunqwsClient from './src/WRunqwsClient.mjs'
//import WRunqwsClient from './dist/w-runqws-client.umd.js'
import _ from 'lodash-es'

//client: Consumer

let opt = {
    url: 'ws://127.0.0.1:8080',
    getToken: () => 'demo-token', //伺服器以verifyConn驗證身分時給
    //takeNumLimit: 1, //0 for non-blocking, 1~n for blocking and need to call cb() in queueChange
}

let missionTopic = 'merge|texts'

let dtqs = {}

//new
let wo = new WRunqwsClient(opt)

wo.on('connOpen', function() {
    console.log('client nodejs[port:8080]: connOpen')

    //subTopic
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

        //pid
        let pid = input.pid

        //q
        let q = {
            topic,
            id,
            input,
            output: input.label.replace('#', ''),
            state,
        }

        //default
        if (!dtqs[pid]) {
            dtqs[pid] = {
                num: input.num,
                qs: []
            }
        }

        //save queue
        dtqs[pid].qs.push(q)

        //all get
        if (dtqs[pid].qs.length === input.num) {

            //order
            dtqs[pid].qs = _.orderBy(dtqs[pid].qs, 'input.n')

            //output
            output = {
                result: {
                    text: _.join(_.map(dtqs[pid].qs, 'output'), ''),
                    data: new Uint8Array([66, 97, 115]),
                },
            }

            //state
            state = 'finish'

            //modifyQueue, response result from lastone queue
            wo.modifyQueue(topic, id, input, output, state)
                .catch(function(err) {
                    console.log('client nodejs[port:8080]: modifyQueue failed', err)
                })

            //delete
            delete dtqs[pid]

        }

    }

})
