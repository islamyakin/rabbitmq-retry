const amqp = require('amqplib');

async function setup() {
  const connection = await amqp.connect('amqp://localhost');
  const channel = await connection.createChannel();

  const mainExchange = 'order.exchange';
  const retryExchange = 'order.retry.exchange';
  const dlqExchange = 'order.dlq.exchange';

  const mainQueue = 'order';
  const retryQueue = 'order.retry';
  const dlqQueue = 'order.dlq';

  const mainRoutingKey = 'order.created';
  const retryRoutingKey = 'order.retry';
  const dlqRoutingKey = 'order.dlq';

  // Main exchange
  await channel.assertExchange(mainExchange, 'direct', {
    durable: true,
  });

  // Retry exchange
  await channel.assertExchange(retryExchange, 'direct', {
    durable: true,
  });

  // DLQ exchange
  await channel.assertExchange(dlqExchange, 'direct', {
    durable: true,
  });

  // Main queue
  await channel.assertQueue(mainQueue, {
    durable: true,
    deadLetterExchange: retryExchange,
    deadLetterRoutingKey: retryRoutingKey,
  });

  // Retry queue
  await channel.assertQueue(retryQueue, {
    durable: true,
    messageTtl: 5000,
    deadLetterExchange: mainExchange,
    deadLetterRoutingKey: mainRoutingKey,
  });

  // DLQ queue
  await channel.assertQueue(dlqQueue, {
    durable: true,
  });

  await channel.bindQueue(mainQueue, mainExchange, mainRoutingKey);
  await channel.bindQueue(retryQueue, retryExchange, retryRoutingKey);
  await channel.bindQueue(dlqQueue, dlqExchange, dlqRoutingKey);

  console.log('RabbitMQ setup completed');

  await channel.close();
  await connection.close();
}

setup().catch(console.error);
