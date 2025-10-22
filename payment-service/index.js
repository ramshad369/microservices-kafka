// payment-service/index.js
const express = require('express');
const mysql = require('mysql2/promise');
const redis = require('redis');
const { Kafka } = require('kafkajs');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3004;

// MySQL Connection Pool
const pool = mysql.createPool({
  uri: process.env.DATABASE_URL,
  waitForConnections: true,
  connectionLimit: 10,
});

// Redis Connection
const redisClient = redis.createClient({
  url: process.env.REDIS_URL,
});
redisClient.connect();

// Kafka Setup
const kafka = new Kafka({
  clientId: 'payment-service',
  brokers: [process.env.KAFKA_BROKER],
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'payment-service-group' });

// Initialize Database
async function initDB() {
  const connection = await pool.getConnection();
  
  await connection.query(`
    CREATE TABLE IF NOT EXISTS payments (
      id INT AUTO_INCREMENT PRIMARY KEY,
      order_id INT NOT NULL,
      user_id INT NOT NULL,
      amount DECIMAL(10, 2) NOT NULL,
      status VARCHAR(50) DEFAULT 'pending',
      payment_method VARCHAR(50),
      transaction_id VARCHAR(255),
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
  `);
  
  connection.release();
  console.log('Payment table created');
}

// Kafka Producer
async function publishEvent(topic, message) {
  await producer.send({
    topic,
    messages: [{ value: JSON.stringify(message) }],
  });
}

// Simulate payment processing
async function processPayment(orderId, userId, amount) {
  // Simulate payment gateway delay
  await new Promise(resolve => setTimeout(resolve, 2000));
  
  // Simulate 90% success rate
  const success = Math.random() > 0.1;
  
  return {
    success,
    transactionId: success ? `TXN${Date.now()}${Math.random().toString(36).substr(2, 9)}` : null,
  };
}

// Kafka Consumer - Listen to payment requests
async function setupConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'payment-events', fromBeginning: false });
  
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());
      
      if (event.type === 'PROCESS_PAYMENT') {
        const { orderId, userId, amount } = event.data;
        const connection = await pool.getConnection();
        
        try {
          // Create payment record
          const [result] = await connection.query(
            'INSERT INTO payments (order_id, user_id, amount, status) VALUES (?, ?, ?, ?)',
            [orderId, userId, amount, 'processing']
          );
          
          const paymentId = result.insertId;
          
          // Process payment
          const paymentResult = await processPayment(orderId, userId, amount);
          
          if (paymentResult.success) {
            // Update payment status
            await connection.query(
              'UPDATE payments SET status = ?, transaction_id = ? WHERE id = ?',
              ['completed', paymentResult.transactionId, paymentId]
            );
            
            // Publish success event
            await publishEvent('payment-events', {
              type: 'PAYMENT_COMPLETED',
              data: { orderId, paymentId, transactionId: paymentResult.transactionId },
            });
            
            console.log(`Payment completed for order ${orderId}`);
          } else {
            // Update payment status
            await connection.query(
              'UPDATE payments SET status = ? WHERE id = ?',
              ['failed', paymentId]
            );
            
            // Publish failure event
            await publishEvent('payment-events', {
              type: 'PAYMENT_FAILED',
              data: { orderId, paymentId },
            });
            
            console.log(`Payment failed for order ${orderId}`);
          }
        } catch (error) {
          console.error('Payment processing error:', error);
        } finally {
          connection.release();
        }
      }
    },
  });
}

// Routes
app.post('/api/payments', async (req, res) => {
  const connection = await pool.getConnection();
  
  try {
    const { orderId, userId, amount, paymentMethod } = req.body;
    
    // Create payment record
    const [result] = await connection.query(
      'INSERT INTO payments (order_id, user_id, amount, payment_method, status) VALUES (?, ?, ?, ?, ?)',
      [orderId, userId, amount, paymentMethod, 'processing']
    );
    
    const paymentId = result.insertId;
    
    // Process payment asynchronously
    processPayment(orderId, userId, amount).then(async (paymentResult) => {
      const conn = await pool.getConnection();
      
      if (paymentResult.success) {
        await conn.query(
          'UPDATE payments SET status = ?, transaction_id = ? WHERE id = ?',
          ['completed', paymentResult.transactionId, paymentId]
        );
        
        await publishEvent('payment-events', {
          type: 'PAYMENT_COMPLETED',
          data: { orderId, paymentId, transactionId: paymentResult.transactionId },
        });
      } else {
        await conn.query(
          'UPDATE payments SET status = ? WHERE id = ?',
          ['failed', paymentId]
        );
        
        await publishEvent('payment-events', {
          type: 'PAYMENT_FAILED',
          data: { orderId, paymentId },
        });
      }
      
      conn.release();
    });
    
    res.status(201).json({ paymentId, status: 'processing' });
  } catch (error) {
    res.status(500).json({ error: error.message });
  } finally {
    connection.release();
  }
});

app.get('/api/payments/:id', async (req, res) => {
  try {
    const { id } = req.params;
    
    // Check cache first
    const cached = await redisClient.get(`payment:${id}`);
    if (cached) {
      return res.json(JSON.parse(cached));
    }
    
    const connection = await pool.getConnection();
    const [payments] = await connection.query('SELECT * FROM payments WHERE id = ?', [id]);
    connection.release();
    
    if (payments.length === 0) {
      return res.status(404).json({ error: 'Payment not found' });
    }
    
    const payment = payments[0];
    
    // Cache the result
    await redisClient.setEx(`payment:${id}`, 3600, JSON.stringify(payment));
    
    res.json(payment);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/payments/order/:orderId', async (req, res) => {
  try {
    const { orderId } = req.params;
    
    const connection = await pool.getConnection();
    const [payments] = await connection.query('SELECT * FROM payments WHERE order_id = ?', [orderId]);
    connection.release();
    
    res.json(payments);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/payments', async (req, res) => {
  try {
    const connection = await pool.getConnection();
    const [payments] = await connection.query('SELECT * FROM payments ORDER BY created_at DESC');
    connection.release();
    
    res.json(payments);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.post('/api/payments/:id/refund', async (req, res) => {
  try {
    const { id } = req.params;
    
    const connection = await pool.getConnection();
    await connection.query('UPDATE payments SET status = ? WHERE id = ?', ['refunded', id]);
    connection.release();
    
    // Invalidate cache
    await redisClient.del(`payment:${id}`);
    
    res.json({ message: 'Payment refunded successfully' });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Start server
async function start() {
  await producer.connect();
  await setupConsumer();
  await initDB();
  
  app.listen(PORT, () => {
    console.log(`Payment service listening on port ${PORT}`);
  });
}

start().catch(console.error);