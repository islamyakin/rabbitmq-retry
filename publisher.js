const amqp = require('amqplib');

async function publish() {
  const connection = await amqp.connect('amqp://localhost');
  const channel = await connection.createChannel();

  const exchange = 'order.exchange';
  const routingKey = 'order.created';

  const message = {
    orderId: 'ORD-001',
    userId: 'USER-001',
    amount: 150000,
  };

  await channel.assertExchange(exchange, 'direct', {
    durable: true,
  });

  channel.publish(
    exchange,
    routingKey,
    Buffer.from(JSON.stringify(message)),
    {
      persistent: true,
      contentType: 'application/json',
    }
  );

  console.log('Message published:', message);

  await channel.close();
  await connection.close();
}

publish().catch(console.error);