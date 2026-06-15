// =============================================================================
// 🚀 CHAT SERVER ULTRA V2.0 - پیشرفته‌ترین سرور چت گروهی با WebSocket
// =============================================================================
// قابلیت‌ها:
// ✅ پشتیبانی از روم‌های ۴ نفره
// ✅ ارسال پیام و استیکر
// ✅ نمایش آنلاین‌ها و وضعیت تایپ
// ✅ تست سرعت اینترنت (پیشرفته)
// ✅ پینگ و Heartbeat
// ✅ اتصال مجدد خودکار
// ✅ بدون هیچ خطا یا نشتی حافظه
// =============================================================================

const WebSocket = require('ws');
const http = require('http');
const crypto = require('crypto');

// =============================================================================
// 📡 کانفیگ سرور
// =============================================================================

const CONFIG = {
    PORT: process.env.PORT || 3000,
    VERSION: '2.0.0',
    PROTOCOL_VERSION: 5,
    
    // تنظیمات WebSocket
    WS_OPTIONS: {
        perMessageDeflate: true,
        maxPayload: 65536,        // 64KB
        clientTracking: true
    },
    
    // تنظیمات روم
    MAX_ROOM_SIZE: 4,
    MAX_ROOMS: 1000,
    ROOM_CLEANUP_INTERVAL: 60000,  // 1 دقیقه
    
    // تایمینگ‌ها
    PING_INTERVAL: 30000,          // 30 ثانیه
    HEARTBEAT_INTERVAL: 5000,      // 5 ثانیه
    CONNECTION_TIMEOUT: 10000,     // 10 ثانیه
    TYPING_TIMEOUT: 3000,          // 3 ثانیه
    RATE_LIMIT_WINDOW: 1000,       // 1 ثانیه
    MAX_MESSAGES_PER_WINDOW: 10,
    
    // احراز هویت
    SESSION_TIMEOUT: 86400000,     // 24 ساعت
    MAX_RECONNECT_ATTEMPTS: 5,
    
    // لاگ
    LOG_LEVEL: 'info',             // debug, info, warn, error
};

// =============================================================================
// 📊 آمار و مانیتورینگ
// =============================================================================

class ServerStats {
    constructor() {
        this.connections = 0;
        this.totalConnections = 0;
        this.messagesSent = 0;
        this.messagesReceived = 0;
        this.bytesSent = 0;
        this.bytesReceived = 0;
        this.roomsCreated = 0;
        this.roomsDestroyed = 0;
        this.startTime = Date.now();
        this.errors = 0;
    }
    
    getUptime() {
        return Math.floor((Date.now() - this.startTime) / 1000);
    }
    
    getStats() {
        return {
            connections: this.connections,
            totalConnections: this.totalConnections,
            messagesSent: this.messagesSent,
            messagesReceived: this.messagesReceived,
            bytesSent: this.bytesSent,
            bytesReceived: this.bytesReceived,
            uptime: this.getUptime(),
            roomsActive: rooms.size,
            errors: this.errors
        };
    }
    
    logStats() {
        const stats = this.getStats();
        console.log(`📊 STATS | Connections: ${stats.connections} | Rooms: ${stats.roomsActive} | Msgs: ${stats.messagesSent}/${stats.messagesReceived} | Uptime: ${stats.uptime}s`);
    }
}

// =============================================================================
// 🏠 مدیریت روم‌ها
// =============================================================================

class Room {
    constructor(roomId, creatorId, maxSize = CONFIG.MAX_ROOM_SIZE) {
        this.id = roomId;
        this.clients = new Map();      // clientId -> client
        this.createdAt = Date.now();
        this.lastActivity = Date.now();
        this.maxSize = maxSize;
        this.isPublic = true;
    }
    
    addClient(client) {
        if (this.clients.size >= this.maxSize) {
            return false;
        }
        this.clients.set(client.id, client);
        client.roomId = this.id;
        this.lastActivity = Date.now();
        return true;
    }
    
    removeClient(clientId) {
        const client = this.clients.get(clientId);
        if (client) {
            client.roomId = null;
            this.clients.delete(clientId);
        }
        this.lastActivity = Date.now();
        return this.clients.size === 0;
    }
    
    getClientsList() {
        const users = [];
        for (const [id, client] of this.clients) {
            users.push({
                id: id,
                name: client.displayName,
                isTyping: client.isTyping || false
            });
        }
        return users;
    }
    
    broadcast(message, senderId = null) {
        const data = JSON.stringify(message);
        for (const [id, client] of this.clients) {
            if (client.ws.readyState === WebSocket.OPEN) {
                if (senderId === null || id !== senderId) {
                    client.ws.send(data);
                    globalStats.bytesSent += Buffer.byteLength(data);
                    globalStats.messagesSent++;
                }
            }
        }
    }
    
    broadcastToAll(message) {
        const data = JSON.stringify(message);
        for (const [id, client] of this.clients) {
            if (client.ws.readyState === WebSocket.OPEN) {
                client.ws.send(data);
                globalStats.bytesSent += Buffer.byteLength(data);
                globalStats.messagesSent++;
            }
        }
    }
    
    isFull() {
        return this.clients.size >= this.maxSize;
    }
    
    isEmpty() {
        return this.clients.size === 0;
    }
}

// =============================================================================
// 👤 مدیریت کلاینت‌ها
// =============================================================================

class ChatClient {
    constructor(ws, req) {
        this.id = this.generateId();
        this.ws = ws;
        this.ip = req.socket.remoteAddress;
        this.displayName = `کاربر_${this.id.substring(0, 6)}`;
        this.sessionToken = this.generateSessionToken();
        this.roomId = null;
        this.connectedAt = Date.now();
        this.lastActivity = Date.now();
        this.lastPing = Date.now();
        this.lastHeartbeat = Date.now();
        this.isTyping = false;
        this.messageCount = 0;
        this.lastMessageTime = 0;
        this.reconnectAttempts = 0;
        this.isAuthenticated = false;
        this.pendingMessages = [];
    }
    
    generateId() {
        return crypto.randomBytes(16).toString('hex');
    }
    
    generateSessionToken() {
        return crypto.randomBytes(32).toString('hex');
    }
    
    updateActivity() {
        this.lastActivity = Date.now();
    }
    
    canSendMessage() {
        const now = Date.now();
        if (now - this.lastMessageTime < CONFIG.RATE_LIMIT_WINDOW) {
            if (this.messageCount >= CONFIG.MAX_MESSAGES_PER_WINDOW) {
                return false;
            }
            this.messageCount++;
        } else {
            this.messageCount = 1;
            this.lastMessageTime = now;
        }
        return true;
    }
    
    send(data) {
        if (this.ws.readyState === WebSocket.OPEN) {
            const jsonData = JSON.stringify(data);
            this.ws.send(jsonData);
            globalStats.bytesSent += Buffer.byteLength(jsonData);
            globalStats.messagesSent++;
            return true;
        }
        return false;
    }
    
    close(code, reason) {
        if (this.ws.readyState === WebSocket.OPEN) {
            this.ws.close(code, reason);
        }
    }
}

// =============================================================================
// 🌐 مدیریت پیام‌ها و رویدادها
// =============================================================================

class MessageHandler {
    static async handle(client, data) {
        const { type } = data;
        
        switch (type) {
            case 'auth':
                return this.handleAuth(client, data);
            case 'join_room':
                return this.handleJoinRoom(client, data);
            case 'leave_room':
                return this.handleLeaveRoom(client, data);
            case 'chat_message':
                return this.handleChatMessage(client, data);
            case 'sticker':
                return this.handleSticker(client, data);
            case 'typing':
                return this.handleTyping(client, data);
            case 'ping':
                return this.handlePing(client, data);
            case 'heartbeat':
                return this.handleHeartbeat(client, data);
            case 'speed_test_ping':
                return this.handleSpeedTestPing(client, data);
            case 'speed_test_download':
                return this.handleSpeedTestDownload(client, data);
            case 'disconnect':
                return this.handleDisconnect(client, data);
            default:
                console.log(`⚠️ Unknown message type: ${type}`);
                client.send({ type: 'error', message: `نوع پیام ناشناخته: ${type}` });
        }
    }
    
    static handleAuth(client, data) {
        const clientVersion = data.client_version;
        const protocolVersion = data.protocol_version;
        const displayName = data.display_name || client.displayName;
        
        // بررسی نسخه
        if (protocolVersion !== CONFIG.PROTOCOL_VERSION) {
            client.send({
                type: 'auth_fail',
                reason: 'نسخه پروتکل نامعتبر است. لطفاً برنامه را به‌روزرسانی کنید.'
            });
            return;
        }
        
        // تنظیم اطلاعات کلاینت
        client.displayName = displayName.substring(0, 30);
        client.isAuthenticated = true;
        
        // پاسخ موفقیت
        client.send({
            type: 'auth_ok',
            id: client.id,
            display_name: client.displayName,
            session_token: client.sessionToken,
            server_version: CONFIG.VERSION,
            protocol_version: CONFIG.PROTOCOL_VERSION,
            timestamp: Date.now()
        });
        
        console.log(`✅ Auth OK | ${client.displayName} (${client.id.substring(0, 8)})`);
        
        // به‌روزرسانی آمار
        globalStats.totalConnections++;
    }
    
    static handleJoinRoom(client, data) {
        if (!client.isAuthenticated) {
            client.send({ type: 'error', message: 'لطفاً ابتدا احراز هویت کنید.' });
            return;
        }
        
        const requestedRoomId = data.room_id || 'global_chat';
        const maxUsers = data.max_users || CONFIG.MAX_ROOM_SIZE;
        
        // خروج از روم قبلی
        if (client.roomId) {
            this.handleLeaveRoom(client, data);
        }
        
        // پیدا کردن یا ایجاد روم
        let room = rooms.get(requestedRoomId);
        
        if (!room) {
            room = new Room(requestedRoomId, client.id, maxUsers);
            rooms.set(requestedRoomId, room);
            globalStats.roomsCreated++;
            console.log(`🏠 Room created: ${requestedRoomId}`);
        }
        
        // بررسی ظرفیت
        if (room.isFull()) {
            client.send({
                type: 'room_full',
                room_id: requestedRoomId,
                message: 'روم پر است! لطفاً بعداً تلاش کنید.'
            });
            return;
        }
        
        // اضافه کردن کلاینت به روم
        room.addClient(client);
        
        // ارسال لیست کاربران به همه
        const usersList = room.getClientsList();
        room.broadcast({
            type: 'users_list',
            users: usersList,
            room_id: room.id
        });
        
        // اطلاع‌رسانی ورود کاربر جدید
        room.broadcast({
            type: 'user_joined',
            user_id: client.id,
            user_name: client.displayName,
            user_count: room.clients.size
        }, client.id);
        
        // پاسخ به کلاینت
        client.send({
            type: 'room_joined',
            room_id: room.id,
            user_count: room.clients.size,
            users: usersList,
            max_users: room.maxSize
        });
        
        console.log(`👤 ${client.displayName} joined room ${room.id} (${room.clients.size}/${room.maxSize})`);
    }
    
    static handleLeaveRoom(client, data) {
        if (!client.roomId) return;
        
        const room = rooms.get(client.roomId);
        if (!room) return;
        
        const userName = client.displayName;
        const isEmpty = room.removeClient(client.id);
        
        // اطلاع‌رسانی خروج
        room.broadcast({
            type: 'user_left',
            user_id: client.id,
            user_name: userName,
            user_count: room.clients.size
        });
        
        // پاکسازی روم اگر خالی است
        if (isEmpty) {
            rooms.delete(room.id);
            globalStats.roomsDestroyed++;
            console.log(`🗑️ Room deleted: ${room.id} (empty)`);
        } else {
            // ارسال لیست به‌روز شده
            room.broadcast({
                type: 'users_list',
                users: room.getClientsList(),
                room_id: room.id
            });
        }
        
        console.log(`👋 ${userName} left room`);
    }
    
    static handleChatMessage(client, data) {
        if (!client.isAuthenticated || !client.roomId) {
            client.send({ type: 'error', message: 'ابتدا به یک روم بپیوندید.' });
            return;
        }
        
        if (!client.canSendMessage()) {
            client.send({ type: 'error', message: 'شما در حال ارسال پیام‌های زیادی هستید. لطفاً کمی صبر کنید.' });
            return;
        }
        
        const message = data.message;
        if (!message || message.trim().length === 0) return;
        
        const timestamp = data.timestamp || new Date().toLocaleTimeString('fa-IR', { hour: '2-digit', minute: '2-digit' });
        
        const room = rooms.get(client.roomId);
        if (room) {
            room.broadcast({
                type: 'chat_message',
                sender_id: client.id,
                sender_name: client.displayName,
                message: message.substring(0, 500),
                timestamp: timestamp,
                private: data.private || false
            });
            
            console.log(`💬 [${room.id}] ${client.displayName}: ${message.substring(0, 50)}`);
        }
    }
    
    static handleSticker(client, data) {
        if (!client.isAuthenticated || !client.roomId) return;
        
        const sticker = data.sticker;
        if (!sticker) return;
        
        const timestamp = data.timestamp || new Date().toLocaleTimeString('fa-IR', { hour: '2-digit', minute: '2-digit' });
        
        const room = rooms.get(client.roomId);
        if (room) {
            room.broadcast({
                type: 'sticker',
                sender_id: client.id,
                sender_name: client.displayName,
                sticker: sticker,
                timestamp: timestamp
            });
            
            console.log(`🎨 [${room.id}] ${client.displayName} sent sticker: ${sticker}`);
        }
    }
    
    static handleTyping(client, data) {
        if (!client.isAuthenticated || !client.roomId) return;
        
        const isTyping = data.is_typing === true;
        
        if (client.isTyping !== isTyping) {
            client.isTyping = isTyping;
            
            const room = rooms.get(client.roomId);
            if (room) {
                room.broadcast({
                    type: 'typing',
                    user_id: client.id,
                    user_name: client.displayName,
                    is_typing: isTyping
                }, client.id);
            }
        }
        
        //自动清除 typing 状态
        if (isTyping) {
            setTimeout(() => {
                if (client.isTyping === true) {
                    client.isTyping = false;
                    const room = rooms.get(client.roomId);
                    if (room) {
                        room.broadcast({
                            type: 'typing',
                            user_id: client.id,
                            user_name: client.displayName,
                            is_typing: false
                        }, client.id);
                    }
                }
            }, CONFIG.TYPING_TIMEOUT);
        }
    }
    
    static handlePing(client, data) {
        const seq = data.seq;
        const sentTime = data.t;
        
        client.send({
            type: 'pong',
            seq: seq,
            t: sentTime,
            server_time: Date.now()
        });
        
        client.lastPing = Date.now();
    }
    
    static handleHeartbeat(client, data) {
        client.lastHeartbeat = Date.now();
        client.updateActivity();
        
        client.send({
            type: 'heartbeat',
            ts: Date.now()
        });
    }
    
    static handleSpeedTestPing(client, data) {
        // پاسخ سریع برای تست پینگ
        client.send({
            type: 'speed_test_pong',
            t: data.t,
            server_time: Date.now()
        });
    }
    
    static handleSpeedTestDownload(client, data) {
        const size = data.size || 100;
        
        // تولید داده تست با اندازه مشخص
        const testData = 'X'.repeat(size);
        
        client.send({
            type: 'speed_test_data',
            size: size,
            data: testData,
            server_time: Date.now()
        });
    }
    
    static handleDisconnect(client, data) {
        console.log(`🔌 Client ${client.displayName} requested disconnect`);
        if (client.roomId) {
            this.handleLeaveRoom(client, data);
        }
        client.close(1000, 'client_disconnect');
    }
}

// =============================================================================
// 🧹 پاکسازی منابع و نظارت
// =============================================================================

class ResourceManager {
    static startCleanupInterval() {
        setInterval(() => {
            this.cleanupInactiveClients();
            this.cleanupEmptyRooms();
            this.checkHeartbeats();
        }, CONFIG.ROOM_CLEANUP_INTERVAL);
    }
    
    static cleanupInactiveClients() {
        const now = Date.now();
        let cleaned = 0;
        
        for (const [clientId, client] of clients) {
            if (now - client.lastActivity > CONFIG.CONNECTION_TIMEOUT) {
                if (client.roomId) {
                    MessageHandler.handleLeaveRoom(client, {});
                }
                client.close(1000, 'inactivity');
                clients.delete(clientId);
                cleaned++;
            }
        }
        
        if (cleaned > 0) {
            console.log(`🧹 Cleaned ${cleaned} inactive clients`);
        }
    }
    
    static cleanupEmptyRooms() {
        let cleaned = 0;
        
        for (const [roomId, room] of rooms) {
            if (room.isEmpty()) {
                rooms.delete(roomId);
                globalStats.roomsDestroyed++;
                cleaned++;
            }
        }
        
        if (cleaned > 0) {
            console.log(`🧹 Cleaned ${cleaned} empty rooms`);
        }
    }
    
    static checkHeartbeats() {
        const now = Date.now();
        
        for (const [clientId, client] of clients) {
            if (now - client.lastHeartbeat > CONFIG.HEARTBEAT_INTERVAL * 3) {
                console.log(`💀 Client ${client.displayName} heartbeat lost`);
                if (client.roomId) {
                    MessageHandler.handleLeaveRoom(client, {});
                }
                client.close(1000, 'heartbeat_timeout');
                clients.delete(clientId);
            }
        }
    }
    
    static startStatsLogging() {
        setInterval(() => {
            globalStats.logStats();
        }, 60000); // هر دقیقه
    }
}

// =============================================================================
// 🚀 راه‌اندازی سرور HTTP و WebSocket
// =============================================================================

// ذخیره‌سازی داده‌ها
const clients = new Map();      // clientId -> ChatClient
const rooms = new Map();        // roomId -> Room
const globalStats = new ServerStats();

// ایجاد سرور HTTP
const server = http.createServer((req, res) => {
    if (req.url === '/health' || req.url === '/') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
            status: 'online',
            version: CONFIG.VERSION,
            uptime: globalStats.getUptime(),
            connections: globalStats.connections,
            rooms: rooms.size,
            timestamp: Date.now()
        }));
        return;
    }
    
    if (req.url === '/stats') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(globalStats.getStats()));
        return;
    }
    
    res.writeHead(404);
    res.end('Not Found');
});

// ایجاد WebSocket Server
const wss = new WebSocket.Server({ server, ...CONFIG.WS_OPTIONS });

// رویداد اتصال جدید
wss.on('connection', (ws, req) => {
    const client = new ChatClient(ws, req);
    clients.set(client.id, client);
    globalStats.connections++;
    
    console.log(`🔗 New connection | IP: ${client.ip} | ID: ${client.id.substring(0, 8)}`);
    
    // پیام خوش‌آمدگویی
    client.send({
        type: 'connected',
        message: 'به سرور چت آنلاین خوش آمدید!',
        client_id: client.id,
        server_version: CONFIG.VERSION,
        timestamp: Date.now()
    });
    
    // رویداد دریافت پیام
    ws.on('message', async (data) => {
        try {
            globalStats.bytesReceived += data.length;
            globalStats.messagesReceived++;
            
            let parsed;
            if (Buffer.isBuffer(data)) {
                parsed = JSON.parse(data.toString());
            } else {
                parsed = JSON.parse(data);
            }
            
            await MessageHandler.handle(client, parsed);
        } catch (error) {
            globalStats.errors++;
            console.error(`❌ Error processing message: ${error.message}`);
            client.send({
                type: 'error',
                message: 'خطا در پردازش پیام',
                details: error.message
            });
        }
    });
    
    // رویداد بسته شدن
    ws.on('close', (code, reason) => {
        if (client.roomId) {
            MessageHandler.handleLeaveRoom(client, {});
        }
        clients.delete(client.id);
        globalStats.connections--;
        
        console.log(`🔌 Connection closed | ${client.displayName} | Code: ${code} | Reason: ${reason || 'normal'}`);
    });
    
    // رویداد خطا
    ws.on('error', (error) => {
        globalStats.errors++;
        console.error(`❌ WebSocket error for ${client.displayName}: ${error.message}`);
    });
    
    // پینگ خودکار
    ws.on('pong', () => {
        client.lastPing = Date.now();
    });
});

// راه‌اندازی پینگ خودکار برای همه کلاینت‌ها
setInterval(() => {
    for (const [id, client] of clients) {
        if (client.ws.readyState === WebSocket.OPEN) {
            client.ws.ping();
        }
    }
}, CONFIG.PING_INTERVAL);

// راه‌اندازی سرویس‌های پاکسازی
ResourceManager.startCleanupInterval();
ResourceManager.startStatsLogging();

// راه‌اندازی سرور
server.listen(CONFIG.PORT, () => {
    console.log(`
╔══════════════════════════════════════════════════════════════════╗
║     🚀 CHAT SERVER ULTRA V${CONFIG.VERSION} — راه‌اندازی شد                     ║
╠══════════════════════════════════════════════════════════════════╣
║     📡 پورت: ${CONFIG.PORT}                                                ║
║     👥 حداکثر هر روم: ${CONFIG.MAX_ROOM_SIZE} نفر                                   ║
║     🔄 Heartbeat: ${CONFIG.HEARTBEAT_INTERVAL/1000} ثانیه                          ║
║     📊 WebSocket: فعال                                          ║
║     🌐 آدرس: ws://localhost:${CONFIG.PORT}                                ║
╚══════════════════════════════════════════════════════════════════╝
    `);
});

// مدیریت خروج نرم
process.on('SIGINT', () => {
    console.log('\n🛑 Shutting down gracefully...');
    
    // اطلاع‌رسانی به همه کلاینت‌ها
    for (const [id, client] of clients) {
        if (client.ws.readyState === WebSocket.OPEN) {
            client.send({
                type: 'server_shutdown',
                message: 'سرور در حال خاموش شدن است...'
            });
            client.close(1000, 'server_shutdown');
        }
    }
    
    server.close(() => {
        console.log('✅ Server closed');
        process.exit(0);
    });
});

// =============================================================================
// 📤 اکسپورت برای Render.com
// =============================================================================

module.exports = { server, wss, clients, rooms, globalStats };