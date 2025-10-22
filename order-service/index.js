// order-service/index.js
const express = require('express');
const mysql = require('mysql2/promise');
const redis = require('redis');
const { Kafka } = require('kafkajs');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3003;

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
  clientId: 'order-service',
  brokers: [process.env.KAFKA_BROKER],
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'order-service-group' });

// Initialize Database
async function initDB() {
  const connection = await pool.getConnection();
  
  await connection.query(`
    CREATE TABLE IF NOT EXISTS orders (
      id INT AUTO_INCREMENT PRIMARY KEY,
      user_id INT NOT NULL,
      total_amount DECIMAL(10, 2) NOT NULL,
      status VARCHAR(50) DEFAULT 'pending',
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
  `);
  
  await connection.query(`
    CREATE TABLE IF NOT EXISTS order_items (
      id INT AUTO_INCREMENT PRIMARY KEY,
      order_id INT NOT NULL,
      product_id VARCHAR(255) NOT NULL,
      quantity INT NOT NULL,
      price DECIMAL(10, 2) NOT NULL,
      FOREIGN KEY (order_id) REFERENCES orders(id) ON DELETE CASCADE
    )
  `);
  
  connection.release();
  console.log('Order tables created');
}

// Kafka Producer
async function publishEvent(topic, message) {
  await producer.send({
    topic,
    messages: [{ value: JSON.stringify(message) }],
  });
}

// Kafka Consumer - Listen to payment events
async function setupConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'payment-events', fromBeginning: false });
  
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());
      
      if (event.type === 'PAYMENT_COMPLETED') {
        // Update order status when payment is completed
        const { orderId } = event.data;
        const connection = await pool.getConnection();
        await connection.query(
          'UPDATE orders SET status = ? WHERE id = ?',
          ['completed', orderId]
        );
        connection.release();
        
        // Invalidate cache
        await redisClient.del(`order:${orderId}`);
        
        console.log(`Order ${orderId} marked as completed`);
      } else if (event.type === 'PAYMENT_FAILED') {
        const { orderId } = event.data;
        const connection = await pool.getConnection();
        await connection.query(
          'UPDATE orders SET status = ? WHERE id = ?',
          ['failed', orderId]
        );
        connection.release();
        
        // Invalidate cache
        await redisClient.del(`order:${orderId}`);
        
        console.log(`Order ${orderId} marked as failed`);
      }
    },
  });
}

// Routes
app.post('/api/orders', async (req, res) => {
  const connection = await pool.getConnection();
  
  try {
    const { userId, items } = req.body;
    
    // Calculate total amount
    const totalAmount = items.reduce((sum, item) => sum + (item.price * item.quantity), 0);
    
    await connection.beginTransaction();
    
    // Create order
    const [orderResult] = await connection.query(
      'INSERT INTO orders (user_id, total_amount) VALUES (?, ?)',
      [userId, totalAmount]
    );
    
    const orderId = orderResult.insertId;
    
    // Create order items
    for (const item of items) {
      await connection.query(
        'INSERT INTO order_items (order_id, product_id, quantity, price) VALUES (?, ?, ?, ?)',
        [orderId, item.productId, item.quantity, item.price]
      );
    }
    
    await connection.commit();
    
    // Publish event
    await publishEvent('order-events', {
      type: 'ORDER_CREATED',
      data: { orderId, userId, items, totalAmount },
    });
    
    // Trigger payment processing
    await publishEvent('payment-events', {
      type: 'PROCESS_PAYMENT',
      data: { orderId, userId, amount: totalAmount },
    });
    
    res.status(201).json({ orderId, totalAmount, status: 'pending' });
  } catch (error) {
    await connection.rollback();
    res.status(500).json({ error: error.message });
  } finally {
    connection.release();
  }
});

app.get('/api/orders/:id', async (req, res) => {
  try {
    const { id } = req.params;
    
    // Check cache first
    const cached = await redisClient.get(`order:${id}`);
    if (cached) {
      return res.json(JSON.parse(cached));
    }
    
    const connection = await pool.getConnection();
    
    const [orders] = await connection.query('SELECT * FROM orders WHERE id = ?', [id]);
    
    if (orders.length === 0) {
      connection.release();
      return res.status(404).json({ error: 'Order not found' });
    }
    
    const order = orders[0];
    
    const [items] = await connection.query('SELECT * FROM order_items WHERE order_id = ?', [id]);
    
    connection.release();
    
    const result = { ...order, items };
    
    // Cache the result
    await redisClient.setEx(`order:${id}`, 3600, JSON.stringify(result));
    
    res.json(result);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/orders/user/:userId', async (req, res) => {
  try {
    const { userId } = req.params;
    const connection = await pool.getConnection();
    
    const [orders] = await connection.query('SELECT * FROM orders WHERE user_id = ?', [userId]);
    
    connection.release();
    
    res.json(orders);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/orders', async (req, res) => {
  try {
    const connection = await pool.getConnection();
    const [orders] = await connection.query('SELECT * FROM orders ORDER BY created_at DESC');
    connection.release();
    
    res.json(orders);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.put('/api/orders/:id/status', async (req, res) => {
  try {
    const { id } = req.params;
    const { status } = req.body;
    
    const connection = await pool.getConnection();
    await connection.query('UPDATE orders SET status = ? WHERE id = ?', [status, id]);
    connection.release();
    
    // Invalidate cache
    await redisClient.del(`order:${id}`);
    
    res.json({ message: 'Order status updated' });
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
    console.log(`Order service listening on port ${PORT}`);
  });
}

start().catch(console.error);