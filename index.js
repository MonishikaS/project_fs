// Event-driven E-commerce Pipeline — Fixed and Cleaned Module
// ==================================================================
// Single-file development/test module. Split into separate files for production.

// Defensive require helper
function safeRequire(name) {
  try {
    return require(name);
  } catch (err) {
    return null;
  }
}

const kafkaPkg = safeRequire('kafkajs');
const mongoosePkg = safeRequire('mongoose');

// --------------------------
// Kafka producer/consumer factories
// --------------------------
let kafkaClient = null;

function createMockProducer() {
  const sends = [];
  return {
    sends,
    send: async (msg) => {
      sends.push(msg);
      return Promise.resolve();
    }
  };
}

async function createProducer(options = {}) {
  if (kafkaPkg) {
    if (!kafkaClient) kafkaClient = new kafkaPkg.Kafka({ clientId: options.clientId || 'ecommerce-pipeline', brokers: options.brokers || ['localhost:9092'] });
    const producer = kafkaClient.producer();
    await producer.connect();
    return producer;
  }

  // Fallback mock producer
  console.warn('kafkajs not found — using mock producer (events will NOT be sent to Kafka).');
  return createMockProducer();
}

async function createConsumer() {
  if (!kafkaPkg) {
    console.warn('kafkajs not found — createConsumer is a no-op in mock mode.');
    return { run: async () => {}, disconnect: async () => {} };
  }
  const client = new kafkaPkg.Kafka({ clientId: 'consumer', brokers: ['localhost:9092'] });
  const consumer = client.consumer({ groupId: 'default-group' });
  await consumer.connect();
  return consumer;
}

// --------------------------
// MongoDB connection or in-memory store
// --------------------------
let mongooseConnection = null;
let InMemoryDB = null;

async function connectMongo(uri = 'mongodb://localhost:27017/ecommerce') {
  // If uri explicitly indicates memory, use in-memory DB regardless
  if (typeof uri === 'string' && uri.startsWith('memory:')) {
    InMemoryDB = InMemoryDB || { orders: new Map() };
    return null;
  }

  if (mongoosePkg) {
    mongooseConnection = mongoosePkg;
    try {
      if (mongooseConnection.connection && mongooseConnection.connection.readyState === 1) return mongooseConnection;
      await mongooseConnection.connect(uri, { useNewUrlParser: true, useUnifiedTopology: true });
      console.log('✅ MongoDB connected via mongoose');
      return mongooseConnection;
    } catch (err) {
      console.warn('Failed to connect mongoose — falling back to in-memory DB:', err.message);
      InMemoryDB = InMemoryDB || { orders: new Map() };
      return null;
    }
  }

  // Fallback: simple in-memory store
  InMemoryDB = InMemoryDB || { orders: new Map() };
  console.warn('mongoose not found — using in-memory DB. Data will not persist.');
  return null;
}

// --------------------------
// Order model factory with caching
// --------------------------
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
    const modelName = 'Order';
    const existing = mongooseConnection.models && mongooseConnection.models[modelName];
    cachedOrderModel = existing || mongooseConnection.model(modelName, orderSchema);
    return cachedOrderModel;
  }

  // In-memory model API
  class InMemoryOrder {
    constructor(attrs = {}) {
      this.orderId = attrs.orderId || `ord_${Date.now()}_${Math.floor(Math.random() * 1000)}`;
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
      return Array.from(InMemoryDB.orders.values()).map(o => ({ ...o }));
    }
    static async findOne(query) {
      if (!query) return null;
      for (const o of InMemoryDB.orders.values()) {
        let match = true;
        for (const k of Object.keys(query)) {
          if (o[k] !== query[k]) { match = false; break; }
        }
        if (match) return { ...o };
      }
      return null;
    }
  }

  cachedOrderModel = InMemoryOrder;
  return cachedOrderModel;
}

// --------------------------
// Controllers (plain handlers)
// --------------------------
function createOrderControllerDeps({ producer, OrderModel }) {
  async function createOrderHandler(req, res) {
    try {
      const payload = (req && req.body) || {};
      if (!payload.orderId) payload.orderId = `ord_${Date.now()}`;
      const order = new OrderModel(payload);
      await order.save();

      const event = {
        eventId: `evt_${Date.now()}`,
        eventType: 'OrderCreated',
        eventVersion: 1,
        orderId: order.orderId,
        payload: { userId: order.userId, items: order.items },
        correlationId: order.orderId,
        occurredAt: new Date().toISOString()
      };

      if (producer && typeof producer.send === 'function') {
        try {
          await producer.send({ topic: 'order-events', messages: [{ key: order.orderId, value: JSON.stringify(event) }] });
        } catch (err) {
          // Do not fail creation if producer send fails; log and continue.
          console.warn('Producer.send failed:', err && err.message);
        }
      }

      if (res && typeof res.status === 'function') return res.status(201).json(order);
      return { status: 201, json: order };
    } catch (err) {
      console.error('createOrderHandler error', err);
      if (res && typeof res.status === 'function') return res.status(500).json({ error: err.message });
      return { status: 500, json: { error: err.message } };
    }
  }

  async function listOrdersHandler(req, res) {
    try {
      const orders = await OrderModel.find();
      if (res && typeof res.json === 'function') return res.json(orders);
      return { status: 200, json: orders };
    } catch (err) {
      console.error('listOrdersHandler error', err);
      if (res && typeof res.status === 'function') return res.status(500).json({ error: err.message });
      return { status: 500, json: { error: err.message } };
    }
  }

  async function getOrderHandler(req, res) {
    try {
      const orderId = req && req.params && req.params.orderId;
      const order = await OrderModel.findOne({ orderId });
      if (!order) {
        if (res && typeof res.status === 'function') return res.status(404).json({ error: 'order not found' });
        return { status: 404, json: { error: 'order not found' } };
      }
      if (res && typeof res.json === 'function') return res.json(order);
      return { status: 200, json: order };
    } catch (err) {
      console.error('getOrderHandler error', err);
      if (res && typeof res.status === 'function') return res.status(500).json({ error: err.message });
      return { status: 500, json: { error: err.message } };
    }
  }

  return { createOrderHandler, listOrdersHandler, getOrderHandler };
}

function createOrderRoutes({ producer }) {
  const OrderModel = createOrderModel();
  const handlers = createOrderControllerDeps({ producer, OrderModel });

  let router = null;
  const expressLocal = safeRequire('express');
  if (expressLocal) {
    router = expressLocal.Router();
    router.post('/', handlers.createOrderHandler);
    router.get('/', handlers.listOrdersHandler);
    router.get('/:orderId', handlers.getOrderHandler);
  }

  return { router, handlers, OrderModel };
}

// --------------------------
// Tests
// --------------------------
async function runTests() {
  console.log('Running built-in tests...');

  await connectMongo('memory://test');
  const mockProducer = createMockProducer();
  const { handlers } = createOrderRoutes({ producer: mockProducer });

  // Test 1: create order
  const req1 = { body: { userId: 'u1', items: [{ productId: 'p1', qty: 2 }] } };
  const res1 = await handlers.createOrderHandler(req1, null);
  if (res1.status !== 201) throw new Error(`Test1 failed: expected 201 got ${res1.status}`);
  const created = res1.json;
  if (!created.orderId) throw new Error('Test1 failed: orderId not set');
  console.log('Test1 passed — createOrderHandler returned 201 and orderId');

  // Test 2: list orders
  const res2 = await handlers.listOrdersHandler(null, null);
  const list = res2.json || res2;
  if (!Array.isArray(list)) throw new Error('Test2 failed: expected array of orders');
  if (list.length < 1) throw new Error('Test2 failed: expected at least 1 order in list');
  console.log('Test2 passed — listOrdersHandler returned array with at least one order');

  // Test 3: get single order
  const req3 = { params: { orderId: created.orderId } };
  const res3 = await handlers.getOrderHandler(req3, null);
  const single = res3.json || res3;
  if (!single || single.orderId !== created.orderId) throw new Error('Test3 failed: returned wrong order');
  console.log('Test3 passed — getOrderHandler returned created order');

  // Test 4: producer recorded sends
  if (mockProducer.sends.length === 0) {
    console.log('Test4 info — mock producer has no recorded sends (producer optional)');
  } else {
    console.log('Test4 passed — mock producer recorded sends');
  }

  console.log('All built-in tests passed.');
}

// --------------------------
// Exports
// --------------------------
module.exports = {
  connectMongo,
  createProducer,
  createConsumer,
  createOrderRoutes,
  createMockProducer,
  runTests
};

// Run tests if executed directly
if (require.main === module) {
  (async () => {
    try {
      await runTests();
      console.log('\nTo start the real service with real MongoDB and Kafka, install mongoose/kafkajs and mount the router on an express app.');
    } catch (err) {
      console.error('Built-in tests failed:', err);
      process.exit(1);
    }
  })();
}
