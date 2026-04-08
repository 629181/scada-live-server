const WebSocket = require('ws');
const { MongoClient } = require('mongodb');
const express = require('express');
const app = express();

// --- CONFIGURATION ---
const PORT = process.env.PORT || 8080;
const MONGO_URI = process.env.MONGO_URI || "mongodb+srv://NextGen:%23Radon690@cluster0.wzzolu6.mongodb.net/SCADA_DB?retryWrites=true&w=majority&appName=Cluster0"; // Get this from MongoDB Atlas
const DB_NAME = "SCADA_DB";
const COLLECTION_NAME = "layouts";

app.use(express.json({ limit: '50mb' })); // Allows large layout files

// 🔥 FIX: In-memory tag value storage (stores latest value from controller/device)
const tagValueStore = new Map();

let db, layoutCollection;

// --- MONGODB CONNECTION ---
async function connectDB() {
    try {
        const client = new MongoClient(MONGO_URI);
        await client.connect();
        db = client.db(DB_NAME);
        layoutCollection = db.collection(COLLECTION_NAME);
        console.log("📦 Connected to MongoDB Cluster");
    } catch (err) {
        console.error("❌ MongoDB Connection Error:", err);
    }
}
connectDB();

// --- HTTP ENDPOINTS (For Layout Storage) ---

// 1. SAVE Layout (Called by Designer)
app.post('/api/layout', async (req, res) => {
    try {
        const layoutData = req.body;
        // Use upsert to always overwrite the single "current_layout" document
        await layoutCollection.updateOne(
            { id: "current_layout" },
            { $set: { data: layoutData, updatedAt: new Date() } },
            { upsert: true }
        );
        console.log("💾 Layout saved to MongoDB");
        res.status(200).send({ status: "Success" });
    } catch (err) {
        res.status(500).send({ error: err.message });
    }
});

// 2. FETCH Layout (Called by Runtime)
app.get('/api/layout', async (req, res) => {
    try {
        const doc = await layoutCollection.findOne({ id: "current_layout" });
        if (doc) {
            res.status(200).json(doc.data);
        } else {
            res.status(404).send([]);
        }
    } catch (err) {
        res.status(500).send({ error: err.message });
    }
});

// --- WEBSOCKET LOGIC (For Live Tag Data) ---
const server = app.listen(PORT, () => {
    console.log(`🚀 SCADA Server running on http://localhost:${PORT}`);
});

const wss = new WebSocket.Server({ server });

wss.on('connection', (ws) => {
    console.log("🔗 New Client Connected (Main or Runtime)");

    ws.on('message', (data) => {
        const message = data.toString();

        try {
            const json = JSON.parse(message);

            // 🔥 FIX: Handle "get_value" action from Runtime on connection
            if (json.action === "get_value") {
                const tag = json.tag;
                const storedValue = tagValueStore.get(tag);

                if (storedValue !== undefined) {
                    // Send stored value back to requesting client
                    const response = {
                        tag: tag,
                        value: storedValue,
                        action: "value_response"
                    };
                    ws.send(JSON.stringify(response));
                    console.log(`📤 Sent ${tag}=${storedValue} to requesting client`);
                } else {
                    console.log(`⚠️  Tag "${tag}" not found in store. May be received later.`);
                }
            }
            // 🔥 FIX: Store tag values from SCADA_GUI or controller updates
            else if (json.tag && json.value !== undefined) {
                tagValueStore.set(json.tag, json.value);
                console.log(`💾 Stored ${json.tag}=${json.value}`);

                // Broadcast tag updates to all OTHER clients
                wss.clients.forEach((client) => {
                    if (client !== ws && client.readyState === WebSocket.OPEN) {
                        client.send(message);
                    }
                });
            }
        } catch (e) {
            console.error("❌ JSON Parse Error:", e.message);
        }
    });

    ws.on('close', () => console.log("❌ Client disconnected"));
});