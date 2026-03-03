import { AMQPChannel, AMQPClient, AMQPWebSocketClient } from "@cloudamqp/amqp-client";
import "dotenv/config"
import {withTimeout} from "./utils/timeout"
import {notificationPayload} from "./types/notification_types"
import { QueueMethod } from "@cloudamqp/amqp-client/amqp-frame";

const CLOUD_AMQP_URL = process.env.CLOUDAMQP_URL;
const EXCHANGE = "myExchange"
const QUEUE = "my_messages.notifications";
const ROUTING_KEY = "notification";
const DEAD_LETTER_EXCHANGE = "myExchange.dlx";
const DEAD_LETTER_QUEUE = "my_messages.notifications.dlq";
const PREFETCH_COUNT = 10;
const MAX_RETRIES = 5;
const RETRY_DELAY_MS = 5000;

// this is just a dummy logger for testing, for minimal performance overhead, pino or winston will be implemented instead, "npm install pino"

const log = {
  info : (msg: string, meta?:object) => {
    console.log(JSON.stringify({level: "info", msg, ...meta, ts: new Date().toISOString() }))
  },
  error: (msg: string , meta?: object) => {
    console.error(JSON.stringify({level: "error", msg, ...meta, ts: new Date().toISOString() }))
  }
}

async function setupTopology(channel : AMQPChannel){

  // dead letter exchange & queue --> catchs repeatedly failed messeges

  await channel.exchangeDeclare(DEAD_LETTER_EXCHANGE, "direct", {durable:true});
  await channel.queue(DEAD_LETTER_QUEUE, {durable:true});
  await channel.queueBind(DEAD_LETTER_QUEUE, DEAD_LETTER_EXCHANGE, ROUTING_KEY);


  // main exchange and queue 

  await channel.exchangeDeclare(EXCHANGE, "direct", {durable:true});

  await channel.queue(
    QUEUE,
    { durable: true },
    {
      "x-dead-letter-exchange": DEAD_LETTER_EXCHANGE,
      "x-dead-letter-routing-key": ROUTING_KEY,
    },
  );
    
    await channel.queueBind(QUEUE, EXCHANGE, ROUTING_KEY);

    await channel.prefetch(PREFETCH_COUNT);

}

async function handleMessage(payload : notificationPayload){
  log.info("processing message", {email: payload.email, name: payload.name});

  // simulate async work
  await new Promise((res)=> setTimeout(res, 50));
}


// consumer logic

async function startConsuming(channel: AMQPChannel){
  const q = await channel.queue(QUEUE, {durable:true});

  let counter = 0;
  await q.subscribe({noAck:false}, async(msg)=> {
    const msgIndex = ++counter;

    try{
      const raw = msg.bodyToString();

      if(!raw) {
        throw new Error("empty message body")
      }

      const payload = JSON.parse(raw) as notificationPayload;
      await handleMessage(payload);


      // tell broker : message processed, remove from queue
      await msg.ack();
      log.info("message acked", {msgIndex, email: payload.email});
    }
    catch(error){
      log.error("failed to process messages - sending to dead letter queue", {msgIndex, 
        error: error instanceof Error ? error.message : String(error),
    });
    await msg.nack(false);
    }
  })

  log.info("consumer started", {queue : QUEUE, prefetch : PREFETCH_COUNT});
}