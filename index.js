// index.js — Fullstack Event-Driven E-commerce Pipeline (Frontend + Backend)
// ==========================================================================

const express = require('express');
const path = require('path');
const cors = require('cors');

// --- Safe dynamic imports for optional modules (Kafka, Mongo) ---
function safeRequire(name) {
  try { return require(name); }
  catch { return null; }
}

const kafkaPkg = safeRequire('kafkajs');
const mongoosePkg = safeRequire('mongoose');

// --- Shared: Mock Kafka producer for environments without Kafka ---
let kafkaClient = null;
function createMockProducer() {
  const sends = [];
  return {
    sends,
    send: async (msg) => {
      sends.push(msg);
      console.log('⚠️ Mock Kafka event:', msg);
      return Promise.resolve();
    }
  };
}

async function createProducer() {
  if (process.env.KAFKA_DISABLED || !kafkaPkg) {
    console.warn('⚠️ Kafka disabled (mock mode)');
    return createMockProducer();
  }

  if (!kafkaClient) kafkaClient = new kafkaPkg.Kafka({ clientId: 'ecommerce-pipeline', brokers: ['localhost:9092'] });
  const producer = kafkaClient.producer();
  await producer.connect();
  console.log('✅ Connected to Kafka broker');
  return producer;
}

// --- Shared: MongoDB or fallback in-memory database ---
let mongooseConnection = null;
let InMemoryDB = { orders: new Map() };

async function connectMongo(uri = process.env.MONGODB_URI || 'memory://test') {
  if (typeof uri === 'string' && uri.startsWith('memory:')) {
    console.warn('🧠 Using in-memory database (no MongoDB).');
    return null;
  }

  if (mongoosePkg) {
    mongooseConnection = mongoosePkg;
    try {
      await mongooseConnection.connect(uri);
      console.log('✅ Connected to MongoDB');
      return mongooseConnection;
    } catch (err) {
      console.warn('⚠️ Failed to connect to MongoDB — using in-memory DB:', err.message);
      return null;
    }
  }

  console.warn('⚠️ Mongoose not installed — using in-memory DB.');
  return null;
}

// --- Order Model (Mongo or in-memory) ---
let cachedOrderModel = null;
function createOrderModel() {
  if (cachedOrderModel) return cachedOrderModel;

  if (mongooseConnection) {
    const { Schema } = mongooseConnection;
    const orderSchema = new Schema({
      orderId: { type: String, unique: true },
      userId: String,
      items: [{ productId: String, qty: Number }],
      status: { type: String, default: 'CREATED' },
      events: [{ type: Object }]
    });
    cachedOrderModel = mongooseConnection.model('Order', orderSchema);
    return cachedOrderModel;
  }

  class InMemoryOrder {
    constructor(attrs = {}) {
      this.orderId = attrs.orderId || `ord_${Date.now()}`;
      this.userId = attrs.userId || null;
      this.items = attrs.items || [];
      this.status = attrs.status || 'CREATED';
      this.events = attrs.events || [];
    }
    async save() {
      InMemoryDB.orders.set(this.orderId, JSON.parse(JSON.stringify(this)));
      return this;
    }
    static async find() {
      return Array.from(InMemoryDB.orders.values());
    }
    static async findOne(query) {
      for (const o of InMemoryDB.orders.values()) {
        if (o.orderId === query.orderId) return { ...o };
      }
      return null;
    }
  }

  cachedOrderModel = InMemoryOrder;
  return cachedOrderModel;
}

// --- Controller Handlers ---
function createOrderController({ producer, OrderModel }) {
  const createOrderHandler = async (req, res) => {
    try {
      const payload = req.body || {};
      const order = new OrderModel(payload);
      await order.save();

      const event = {
        eventId: `evt_${Date.now()}`,
        eventType: 'OrderCreated',
        orderId: order.orderId,
        payload: { userId: order.userId, items: order.items },
        occurredAt: new Date().toISOString()
      };

      if (producer && producer.send) {
        await producer.send({ topic: 'order-events', messages: [{ key: order.orderId, value: JSON.stringify(event) }] });
      }

      res.status(201).json(order);
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  };

  const listOrdersHandler = async (req, res) => {
    const orders = await OrderModel.find();
    res.json(orders);
  };

  const getOrderHandler = async (req, res) => {
    const order = await OrderModel.findOne({ orderId: req.params.orderId });
    if (!order) return res.status(404).json({ error: 'Order not found' });
    res.json(order);
  };

  return { createOrderHandler, listOrdersHandler, getOrderHandler };
}

// --- Express app startup ---
(async () => {
  await connectMongo();
  const producer = await createProducer();
  const OrderModel = createOrderModel();
  const { createOrderHandler, listOrdersHandler, getOrderHandler } = createOrderController({ producer, OrderModel });

  const app = express();
  app.use(cors());
  app.use(express.json());

  // API routes
  app.post('/api/orders', createOrderHandler);
  app.get('/api/orders', listOrdersHandler);
  app.get('/api/orders/:orderId', getOrderHandler);

  // Frontend UI (simple HTML + JS)
  app.get('/', (req, res) => {
    res.send(`
      <!DOCTYPE html>
      <html lang="en">
      <head>
        <meta charset="UTF-8" />
        <title>🚀 E-commerce Orders</title>
        <style>
          body { font-family: Arial; padding: 2rem; background: #fafafa; }
          button { padding: 10px 20px; background: #4CAF50; color: white; border: none; cursor: pointer; }
          button:hover { background: #45a049; }
          .order { margin: 10px 0; padding: 10px; background: #fff; border-radius: 8px; box-shadow: 0 1px 4px rgba(0,0,0,0.1); }
        </style>
      </head>
      <body>
        <h1>🚀 Event-driven E-commerce Orders</h1>
        <button id="create">Create New Order</button>
        <h2>Existing Orders</h2>
        <div id="orders"></div>
        <script>
          async function loadOrders() {
            const res = await fetch('/api/orders');
            const data = await res.json();
            const list = document.getElementById('orders');
            list.innerHTML = data.map(o => '<div class=\"order\"><b>' + o.orderId + '</b> — ' + o.status + '</div>').join('');
          }
          document.getElementById('create').onclick = async () => {
            await fetch('/api/orders', { method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({ userId:'u1', items:[{productId:'p1', qty:1}] }) });
            loadOrders();
          };
          loadOrders();
        </script>
      </body>
      </html>
    `);
  });

  const PORT = process.env.PORT || 4001;
  app.listen(PORT, '0.0.0.0', () => console.log(`✅ Fullstack app running at http://localhost:${PORT}`));
})();
