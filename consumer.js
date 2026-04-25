const amqp = require('amqplib');

const MAX_RETRY = 3;

async function consume() {
  const connection = await amqp.connect('amqp://localhost');
  const channel = await connection.createChannel();

  const mainQueue = 'order';
  const retryExchange = 'order.retry.exchange';
  const retryRoutingKey = 'order.retry';

  const dlqExchange = 'order.dlq.exchange';
  const dlqRoutingKey = 'order.dlq';

  await channel.assertQueue(mainQueue, {
    durable: true,
    deadLetterExchange: 'order.retry.exchange',
    deadLetterRoutingKey: 'order.retry',
  });

  channel.prefetch(1);

  console.log('Waiting for messages...');

  channel.consume(mainQueue, async (msg) => {
    if (!msg) return;

    const content = JSON.parse(msg.content.toString());
    const headers = msg.properties.headers || {};
    const retryCount = headers['x-retry-count'] || 0;

    try {
      console.log('Processing message:', content);
      console.log('Retry count:', retryCount);

      // Simulasi error
      throw new Error('Payment service timeout');

      // Jika sukses:
      // channel.ack(msg);
    } catch (error) {
      console.error('Failed to process message:', error.message);

      if (retryCount >= MAX_RETRY) {
        console.log('Max retry reached. Sending message to DLQ...');

        channel.publish(
          dlqExchange,
          dlqRoutingKey,
          Buffer.from(JSON.stringify(content)),
          {
            persistent: true,
            contentType: 'application/json',
            headers: {
              ...headers,
              'x-retry-count': retryCount,
              'x-error-message': error.message,
              'x-failed-at': new Date().toISOString(),
            },
          }
        );

        channel.ack(msg);
        return;
      }

      console.log('Sending message to retry queue...');

      channel.publish(
        retryExchange,
        retryRoutingKey,
        Buffer.from(JSON.stringify(content)),
        {
          persistent: true,
          contentType: 'application/json',
          headers: {
            ...headers,
            'x-retry-count': retryCount + 1,
            'x-error-message': error.message,
          },
        }
      );

      channel.ack(msg);
    }
  });
}

consume().catch(console.error);