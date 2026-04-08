import { createServer } from 'node:http'
import Redis from 'ioredis' // v5.6.1
import staticHandler from 'serve-handler' // v6.1.6
import { WebSocketServer } from 'ws' // v8.18.2
import { Kafka } from 'kafkajs'

const kafka = new Kafka({
  clientId: 'chat-app',
  brokers: ['0.0.0.0:9092']
})
const producer = kafka.producer()
await producer.connect()

const consumer =  kafka.consumer({
  groupId: 'chat-consumer'
})
await consumer.connect()
consumer.subscribe({topic: 'chat', fromBeginning: true})

// serve static files
const server = createServer((req, res) => {
  return staticHandler(req, res, { public: 'web' })
})

const wss = new WebSocketServer({ server })
wss.on('connection', async client => {
  console.log('Client connected')
  client.on('message', async msg => {
    console.log(`Sending message: ${msg}`)
    await producer.send({
      topic: 'chat',
      messages: [{value: msg.toString()}]
    })
  })

  // load previous messages from the history service
  const historyConsumer = kafka.consumer({ 
    groupId: `history-consumer-${Date.now()}` 
  })
  
  await historyConsumer.connect()
  await historyConsumer.subscribe({ topic: 'chat', fromBeginning: true })
  
  await historyConsumer.run({
    eachMessage: async ({ message }) => {
      client.send(JSON.stringify({
        text: message.value.toString(),
        timestamp: message.timestamp,
      }))
    }
  })

})


consumer.run({
  eachMessage: async ({topic, partition, message}) => {
    console.log(`Broadcasting message: ${message.value.toString()}`)
    const msg = {
        text: message.value.toString(),
        timestamp: Date.now(),
      }
    broadcast(JSON.stringify(msg))
  }
})

function broadcast(msg) {
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg)
    }
  }
}

server.listen(process.argv[2] || 8080)
