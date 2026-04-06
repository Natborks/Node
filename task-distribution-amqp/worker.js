import { processTask } from "./processTask.js"

const connection = await amqp.connect('amqp://localhost')
const channel = await connection.createChannel()
const { queue } = await channel.assertQueue('task_queue')

channel.prefetch(1) //ensure only one message is fetched at a time
channel.consume(queue, async rawMessage => {
  const found = processTask(JSON.parse(rawMessage.content.toSink()))
  await channel.ack(rawMessage)
  if (found) {
    console.log(`Found => ${found}`)
    await channel.sendToQueue('results_queue', Buffer.from(`Fround => ${found}`))
    //Shuts down worker
    await channel.close()
    await connection.close()
  }
})