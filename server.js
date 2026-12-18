
const express = require("express");
const fs = require("fs");
const path = require("path");
const http = require("http");
const WebSocket = require("ws");

const app = express();
const server = http.createServer(app);

app.use(express.json({ limit: "2mb" }));

const FILE = process.env.DATA_FILE ||
    path.join(__dirname, "contacts.json");

const API_KEY = process.env.API_KEY;

// Check API key
function checkKey(req, res, next) {
    if (!API_KEY || req.headers["x-api-key"] !== API_KEY) {
        return res.status(401).json({
            success: false,
            message: "Unauthorized"
        });
    }
    next();
}

// Create contacts file
if (!fs.existsSync(FILE)) {
    fs.writeFileSync(FILE, JSON.stringify([]));
}

// Save contacts
app.post("/save-contacts", checkKey, (req, res) => {
    const contacts = req.body.contacts;

    if (!Array.isArray(contacts)) {
        return res.status(400).json({
            success: false,
            message: "Invalid contacts"
        });
    }

    try {
        fs.writeFileSync(FILE, JSON.stringify(contacts, null, 2));

        res.json({
            success: true,
            message: "Contacts saved successfully",
            total: contacts.length
        });
    } catch (error) {
        res.status(500).json({
            success: false,
            message: "Storage error"
        });
    }
});

// Get contacts
app.get("/get-contacts", checkKey, (req, res) => {
    try {
        const contacts = JSON.parse(
            fs.readFileSync(FILE, "utf8")
        );

        res.json({
            success: true,
            contacts: contacts
        });
    } catch (error) {
        res.status(500).json({
            success: false,
            message: "Could not read contacts"
        });
    }
});

// WebSocket server for WebRTC
const wss = new WebSocket.Server({ noServer: true });

const rooms = new Map();

server.on("upgrade", (request, socket, head) => {
console.log("WebSocket request:", request.url);
    if (request.url !== "/signal") {
        socket.destroy();
        return;
    }

    if (!API_KEY ||
        request.headers["x-api-key"] !== API_KEY) {
        socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
        socket.destroy();
        return;
    }

    wss.handleUpgrade(request, socket, head, (ws) => {
        wss.emit("connection", ws, request);
    });
});

wss.on("connection", (ws) => {

    let roomName = null;

    ws.on("message", (data) => {

        try {
            const msg = JSON.parse(data.toString());

            // Join room
            if (msg.type === "join") {

                if (typeof msg.room !== "string" ||
                    !/^[a-zA-Z0-9_-]{1,50}$/.test(msg.room)) {
                    ws.close();
                    return;
                }

                roomName = msg.room;

                if (!rooms.has(roomName)) {
                    rooms.set(roomName, new Set());
                }

                const room = rooms.get(roomName);

                if (room.size >= 2) {
                    ws.send(JSON.stringify({
                        type: "room-full"
                    }));
                    ws.close();
                    return;
                }

                room.add(ws);

                ws.send(JSON.stringify({
                    type: "joined",
                    peers: room.size
                }));

                if (room.size === 2) {
                    room.forEach(peer => {
                        if (peer !== ws && peer.readyState === WebSocket.OPEN) {
                            peer.send(JSON.stringify({
                                type: "peer-joined"
                            }));
                        }
                    });
                }

                return;
            }

            // Forward WebRTC messages
            if (!roomName) return;

            if (!["offer", "answer", "ice"].includes(msg.type)) {
                return;
            }

            const room = rooms.get(roomName);
            if (!room) return;

            const message = JSON.stringify(msg);

            room.forEach(peer => {
                if (peer !== ws &&
                    peer.readyState === WebSocket.OPEN) {
                    peer.send(message);
                }
            });

        } catch (error) {
            console.log("Invalid message");
        }
    });

    ws.on("close", () => {

        if (!roomName) return;

        const room = rooms.get(roomName);

        if (room) {
            room.delete(ws);

            room.forEach(peer => {
                if (peer.readyState === WebSocket.OPEN) {
                    peer.send(JSON.stringify({
                        type: "peer-left"
                    }));
                }
            });

            if (room.size === 0) {
                rooms.delete(roomName);
            }
        }
    });
});

// Start server
const PORT = process.env.PORT || 3000;

server.listen(PORT, "0.0.0.0", () => {
    console.log("MobileConnect server running on port " + PORT);
});
