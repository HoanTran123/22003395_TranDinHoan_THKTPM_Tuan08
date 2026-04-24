const express = require('express');
const { createClient } = require('redis');
const cors = require('cors');
const { v4: uuidv4 } = require('uuid');
const axios = require('axios');
const mongoose = require('mongoose'); // Thêm mongoose

const app = express();
app.use(express.json());
app.use(cors());

const PORT = process.env.PORT || 8083;
const REDIS_URL = process.env.REDIS_URL || 'redis://192.168.137.225:6379';
const MONGO_URI = process.env.MONGO_URI || 'mongodb://localhost:27017/kiemtra';
const MOVIE_SERVICE_URL = process.env.MOVIE_SERVICE_URL || 'http://192.168.137.207:8082';

// --- MONGODB SCHEMA ---
const bookingSchema = new mongoose.Schema({
    bookingId: { type: String, unique: true },
    userId: String,
    username: String,
    movieId: String,
    movieTitle: String,
    seats: Number,
    showTime: String,
    totalPrice: Number,
    status: { type: String, default: 'PENDING' },
    paidAt: String,
    failReason: String,
    createdAt: { type: Date, default: Date.now }
});

const Booking = mongoose.model('Booking', bookingSchema);

// Schema cho Event Log (Nếu bạn muốn lưu log vào DB thay vì memory)
const eventLogSchema = new mongoose.Schema({
    id: String,
    channel: String,
    data: Object,
    timestamp: { type: Date, default: Date.now }
});
const EventLog = mongoose.model('EventLog', eventLogSchema);

// --- KẾT NỐI REDIS & MONGODB ---
let publisher, subscriber;

async function connectDB() {
    try {
        await mongoose.connect(MONGO_URI);
        console.log('[BookingService] Connected to MongoDB');
    } catch (err) {
        console.error('[BookingService] MongoDB connection error:', err);
        process.exit(1);
    }
}

async function connectRedis() {
    publisher = createClient({ url: REDIS_URL });
    subscriber = createClient({ url: REDIS_URL });
    
    await publisher.connect();
    await subscriber.connect();
    console.log('[BookingService] Connected to Redis');

    // Cập nhật trạng thái Booking khi nhận event từ Redis
    await subscriber.subscribe('PAYMENT_COMPLETED', async (message) => {
        const event = JSON.parse(message);
        await Booking.findOneAndUpdate(
            { bookingId: event.data.bookingId },
            { status: 'CONFIRMED', paidAt: new Date().toISOString() }
        );
        logEvent('PAYMENT_COMPLETED', event.data);
    });

    await subscriber.subscribe('BOOKING_FAILED', async (message) => {
        const event = JSON.parse(message);
        await Booking.findOneAndUpdate(
            { bookingId: event.data.bookingId },
            { status: 'FAILED', failReason: event.data.reason }
        );
        logEvent('BOOKING_FAILED', event.data);
    });
}

async function logEvent(channel, data) {
    const event = new EventLog({ id: uuidv4(), channel, data });
    await event.save();
}

async function publishEvent(channel, data) {
    const event = { id: uuidv4(), channel, data, timestamp: new Date().toISOString(), service: 'booking-service' };
    await publisher.publish(channel, JSON.stringify(event));
    await logEvent(channel, data);
}

// --- ROUTES ---

// POST /bookings - Tạo mới booking
app.post('/bookings', async (req, res) => {
    try {
        const { userId, username, movieId, seats, showTime } = req.body;
        if (!userId || !movieId || !seats || !showTime)
            return res.status(400).json({ error: 'Missing required fields' });

        // Gọi Movie Service kiểm tra phim
        let movie;
        try {
            const resp = await axios.get(`${MOVIE_SERVICE_URL}/movies/${movieId}`);
            movie = resp.data;
        } catch {
            return res.status(404).json({ error: 'Movie not found' });
        }

        if (movie.availableSeats < seats)
            return res.status(400).json({ error: `Only ${movie.availableSeats} seats available` });

        const bookingId = `BK-${Date.now()}-${Math.floor(Math.random() * 1000)}`;
        const totalPrice = movie.price * seats;

        // Lưu vào MongoDB
        const newBooking = new Booking({
            bookingId,
            userId,
            username: username || 'Unknown',
            movieId,
            movieTitle: movie.title,
            seats,
            showTime,
            totalPrice,
            status: 'PENDING'
        });
        await newBooking.save();

        // Reserve seats (Call Movie Service)
        try {
            await axios.patch(`${MOVIE_SERVICE_URL}/movies/${movieId}/seats`, { seats });
        } catch (e) {
            console.warn('[BookingService] Could not update seat count:', e.message);
        }

        // Phát event cho Payment Service
        await publishEvent('BOOKING_CREATED', {
            bookingId,
            userId,
            username: newBooking.username,
            movieId,
            movieTitle: movie.title,
            seats,
            showTime,
            totalPrice,
        });

        res.status(201).json({ message: 'Booking created, awaiting payment', booking: newBooking });
    } catch (err) {
        console.error('[BookingService] Error:', err);
        res.status(500).json({ error: 'Internal server error' });
    }
});

// GET /bookings - Lấy tất cả (sắp xếp mới nhất)
app.get('/bookings', async (req, res) => {
    const list = await Booking.find().sort({ createdAt: -1 });
    res.json(list);
});

// GET /bookings/:id
app.get('/bookings/:id', async (req, res) => {
    const booking = await Booking.findOne({ bookingId: req.params.id });
    if (!booking) return res.status(404).json({ error: 'Booking not found' });
    res.json(booking);
});

// GET /bookings/user/:userId
app.get('/bookings/user/:userId', async (req, res) => {
    const list = await Booking.find({ userId: req.params.userId });
    res.json(list);
});

// GET /events - Lấy lịch sử sự kiện từ DB
app.get('/events', async (req, res) => {
    const logs = await EventLog.find().sort({ timestamp: -1 }).limit(100);
    res.json(logs);
});

app.get('/health', (req, res) => res.json({ status: 'ok', service: 'booking-service', database: 'mongodb' }));

// --- START SERVER ---

async function start() {
  await connectDB(); // Kết nối DB trước
  await connectRedis();

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`[UserService] Running on port http://192.168.137.225:${PORT}`);
  });
}

start().catch(console.error);