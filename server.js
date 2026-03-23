import { WebSocketServer, WebSocket } from 'ws';
import fetch from 'node-fetch';
import http from 'http';
import crypto from 'crypto';

const PORT = process.env.PORT || 8080;
const MAX_SLOTS = 3;

// ─── In-memory slot store ─────────────────────────────────────
// slots: Map of licenseKey -> { userId, discordTag, expiresAt, ws }
const slots = new Map();

// Connected bots (your finder bots)
const finderBots = new Set();

// Connected customers (lua script clients)
const customerConns = new Map(); // licenseKey -> ws

// Recent finds log
const recentFinds = [];

// ─── Webhooks ─────────────────────────────────────────────────
const OWNER_WEBHOOK = process.env.OWNER_WEBHOOK || '';

// ─── Helpers ──────────────────────────────────────────────────
function generateKey() {
    return 'VEX-' + crypto.randomBytes(6).toString('hex').toUpperCase();
}

function formatValue(v) {
    if (v >= 1e9) return `${(v / 1e9).toFixed(2)}B`;
    if (v >= 1e6) return `${(v / 1e6).toFixed(1)}M`;
    if (v >= 1e3) return `${(v / 1e3).toFixed(1)}K`;
    return String(v);
}

function getTierLabel(value) {
    if (value >= 600e6) return 'Legendary';
    if (value >= 300e6) return 'Rare';
    if (value >= 100e6) return 'Uncommon';
    if (value >= 20e6)  return 'Common';
    return 'Below Min';
}

function activeSlots() {
    const now = Date.now();
    // Clean expired
    for (const [key, slot] of slots.entries()) {
        if (slot.expiresAt < now) {
            slots.delete(key);
            // Kick the ws if connected
            const ws = customerConns.get(key);
            if (ws && ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify({ type: 'expired', message: 'Your access has expired.' }));
                ws.close();
            }
            customerConns.delete(key);
            console.log(`⏰ Slot expired: ${key}`);
        }
    }
    return slots.size;
}

async function notifyOwner(text) {
    if (!OWNER_WEBHOOK) return;
    await fetch(OWNER_WEBHOOK, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ content: text }),
    }).catch(() => {});
}

// ─── HTTP API ─────────────────────────────────────────────────
const httpServer = http.createServer(async (req, res) => {
    res.setHeader('Content-Type', 'application/json');
    res.setHeader('Access-Control-Allow-Origin', '*');

    const url = new URL(req.url, `http://localhost`);
    const adminKey = url.searchParams.get('adminKey');
    const validAdmin = adminKey === process.env.ADMIN_KEY;

    // GET /status — public
    if (req.method === 'GET' && url.pathname === '/status') {
        activeSlots();
        res.writeHead(200);
        return res.end(JSON.stringify({
            slotsUsed: slots.size,
            slotsMax: MAX_SLOTS,
            slotsAvailable: MAX_SLOTS - slots.size,
            finderBots: finderBots.size,
            recentFinds: recentFinds.slice(-10),
        }));
    }

    // POST /grant — admin only — grants a slot to a customer
    // Body: { userId, discordTag, hours }
    if (req.method === 'POST' && url.pathname === '/grant') {
        if (!validAdmin) { res.writeHead(403); return res.end(JSON.stringify({ error: 'Forbidden' })); }

        activeSlots();
        if (slots.size >= MAX_SLOTS) {
            res.writeHead(429);
            return res.end(JSON.stringify({ error: 'All slots are full', slotsUsed: slots.size }));
        }

        let body = '';
        req.on('data', d => body += d);
        req.on('end', async () => {
            const { userId, discordTag, hours } = JSON.parse(body);
            const key = generateKey();
            const expiresAt = Date.now() + (hours * 60 * 60 * 1000);

            slots.set(key, { userId, discordTag, hours, expiresAt, grantedAt: Date.now() });

            console.log(`✅ Slot granted: ${key} → ${discordTag} (${hours}h)`);
            await notifyOwner(`✅ **Slot granted** to \`${discordTag}\` — Key: \`${key}\` — ${hours}h — Slots: ${slots.size}/${MAX_SLOTS}`);

            res.writeHead(200);
            res.end(JSON.stringify({ key, expiresAt, hoursGranted: hours, slotsUsed: slots.size }));
        });
        return;
    }

    // POST /revoke — admin only
    if (req.method === 'POST' && url.pathname === '/revoke') {
        if (!validAdmin) { res.writeHead(403); return res.end(JSON.stringify({ error: 'Forbidden' })); }

        let body = '';
        req.on('data', d => body += d);
        req.on('end', () => {
            const { key } = JSON.parse(body);
            if (slots.has(key)) {
                slots.delete(key);
                const ws = customerConns.get(key);
                if (ws && ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({ type: 'revoked', message: 'Your access has been revoked.' }));
                    ws.close();
                }
                customerConns.delete(key);
                res.writeHead(200);
                res.end(JSON.stringify({ ok: true }));
            } else {
                res.writeHead(404);
                res.end(JSON.stringify({ error: 'Key not found' }));
            }
        });
        return;
    }

    // GET /slots — admin only
    if (req.method === 'GET' && url.pathname === '/slots') {
        if (!validAdmin) { res.writeHead(403); return res.end(JSON.stringify({ error: 'Forbidden' })); }
        activeSlots();
        const list = [];
        for (const [key, slot] of slots.entries()) {
            list.push({
                key,
                discordTag: slot.discordTag,
                hoursGranted: slot.hours,
                expiresIn: Math.max(0, Math.floor((slot.expiresAt - Date.now()) / 1000 / 60)) + ' min',
                connected: customerConns.has(key),
            });
        }
        res.writeHead(200);
        return res.end(JSON.stringify(list));
    }

    res.writeHead(404);
    res.end(JSON.stringify({ error: 'Not found' }));
});

// ─── WebSocket ────────────────────────────────────────────────
const wss = new WebSocketServer({ server: httpServer });

wss.on('connection', (ws, req) => {
    ws.isAlive = true;
    ws.on('pong', () => { ws.isAlive = true; });

    ws.on('message', async (raw) => {
        let data;
        try { data = JSON.parse(raw); } catch { return; }

        // ── FINDER BOT: sends finds ──────────────────────────
        if (data.type === 'find') {
            const { name, value, traits, jobid, placeId } = data;
            if (!name || !value || !jobid) return;
            const numValue = Number(value);
            if (isNaN(numValue) || numValue < 20e6) return;

            const find = {
                name, value: numValue,
                traits: traits || [],
                jobid, placeId,
                tier: getTierLabel(numValue),
                timestamp: Date.now(),
            };

            recentFinds.push(find);
            if (recentFinds.length > 100) recentFinds.shift();

            console.log(`📡 Find: ${find.tier} — ${name} (${formatValue(numValue)})`);

            // Mark as finder bot
            finderBots.add(ws);

            // Broadcast to all valid customer slots
            activeSlots();
            const payload = JSON.stringify({
                type:   'find',
                name:   find.name,
                value:  find.value,
                tier:   find.tier,
                traits: find.traits,
                jobid:  find.jobid,
                placeId: find.placeId,
                joinLink: `https://www.roblox.com/games/start?placeId=${placeId}&gameInstanceId=${jobid}`,
            });

            let sent = 0;
            for (const [key, cws] of customerConns.entries()) {
                if (cws.readyState === WebSocket.OPEN && slots.has(key)) {
                    cws.send(payload);
                    sent++;
                }
            }
            console.log(`📤 Broadcasted to ${sent} customers`);

            // Also broadcast to other finder bots
            for (const bot of finderBots) {
                if (bot !== ws && bot.readyState === WebSocket.OPEN) {
                    bot.send(JSON.stringify({ jobid, name, value: numValue, traits: traits || [], placeId }));
                }
            }
            return;
        }

        // ── CUSTOMER: authenticates with license key ─────────
        if (data.type === 'auth') {
            const key = data.key;
            activeSlots();

            if (!slots.has(key)) {
                ws.send(JSON.stringify({ type: 'auth_fail', message: 'Invalid or expired key.' }));
                ws.close();
                return;
            }

            const slot = slots.get(key);
            const msLeft = slot.expiresAt - Date.now();
            if (msLeft <= 0) {
                ws.send(JSON.stringify({ type: 'auth_fail', message: 'Key has expired.' }));
                ws.close();
                slots.delete(key);
                return;
            }

            // Kick old connection if any
            const old = customerConns.get(key);
            if (old && old.readyState === WebSocket.OPEN) old.close();

            customerConns.set(key, ws);
            ws._licenseKey = key;

            ws.send(JSON.stringify({
                type: 'auth_ok',
                message: `Welcome! You have ${Math.floor(msLeft / 1000 / 60)} minutes remaining.`,
                minutesLeft: Math.floor(msLeft / 1000 / 60),
                discordTag: slot.discordTag,
            }));

            console.log(`🔑 Customer connected: ${slot.discordTag} (${Math.floor(msLeft/1000/60)}min left)`);

            // Auto-disconnect when slot expires
            setTimeout(() => {
                if (ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify({ type: 'expired', message: 'Your access has expired. Thank you!' }));
                    ws.close();
                }
                customerConns.delete(key);
                slots.delete(key);
            }, msLeft);

            return;
        }
    });

    ws.on('close', () => {
        finderBots.delete(ws);
        if (ws._licenseKey) customerConns.delete(ws._licenseKey);
    });

    ws.on('error', () => {
        finderBots.delete(ws);
        if (ws._licenseKey) customerConns.delete(ws._licenseKey);
    });
});

// Heartbeat
setInterval(() => {
    for (const ws of wss.clients) {
        if (!ws.isAlive) { ws.terminate(); continue; }
        ws.isAlive = false;
        ws.ping();
    }
    activeSlots(); // also clean expired slots
}, 30000);

httpServer.listen(PORT, () => {
    console.log(`✅ VexHub Server on port ${PORT}`);
    console.log(`📡 WS: wss://your-app.up.railway.app`);
    console.log(`🔧 Admin API: /grant /revoke /slots?adminKey=YOUR_KEY`);
});
