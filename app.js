const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const fs = require("fs");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, path: "/ws" });

let boards = {};     // { boardId : ws }
let browsers = [];   // browser connections
let states = {};     // { boardId: { switches: {...}, connected: true/false } }
let schedules = [];  // store timers

const DB_FILE = "db.json";

// Load DB.json
function loadStates() {
  try {
    let db = JSON.parse(fs.readFileSync(DB_FILE, "utf8"));
    states = db.states || {};
    schedules = db.schedules || [];
  } catch {
    states = {};
    schedules = [];
  }
}
function saveStates() {
  fs.writeFileSync(DB_FILE, JSON.stringify({ states, schedules }, null, 2));
}
loadStates();

// Utility: broadcast to browsers
function broadcast(msg) {
  browsers.forEach((b) => {
    if (b.readyState === WebSocket.OPEN) b.send(JSON.stringify(msg));
  });
}

// Handle schedules execution
function checkSchedules() {
  const now = Date.now();
  schedules.forEach((sch) => {
    if (!sch.done && sch.time <= now) {
      let board = boards[sch.boardId];
      if (board && board.readyState === WebSocket.OPEN) {
        // Send control to board
        board.send(JSON.stringify({
          type: "control",
          boardId: sch.boardId,
          switch: sch.switch,
          state: sch.state
        }));
      }
      // Update state memory
      if (!states[sch.boardId]) states[sch.boardId] = { switches: {}, connected: false };
      states[sch.boardId].switches[sch.switch] = sch.state;
      saveStates();

      sch.done = true;
      broadcast({ type: "schedule_done", schedule: sch });
    }
  });
}
setInterval(checkSchedules, 1000);

// WebSocket
wss.on("connection", (ws) => {
  ws.on("message", (msg) => {
    try {
      let data = JSON.parse(msg);

      // Board hello
      if (data.type === "hello" && data.boardId) {
        boards[data.boardId] = ws;
        if (!states[data.boardId]) states[data.boardId] = { switches: {}, connected: true };
        else states[data.boardId].connected = true;
        saveStates();
        broadcast({ type: "status", boardId: data.boardId, connected: true });
      }

      // Browser hello
      if (data.type === "hello_browser") {
        browsers.push(ws);
        ws.send(JSON.stringify({ type: "init", states, schedules }));
      }

      // Board sends state
      if (data.type === "state" && data.boardId) {
        states[data.boardId] = {
          switches: data.switches || {},
          connected: true
        };
        saveStates();
        broadcast(data);
      }

      // Browser sends control
      if (data.type === "control" && data.boardId) {
        let board = boards[data.boardId];
        if (board && board.readyState === WebSocket.OPEN) {
          board.send(JSON.stringify(data));
        }
        if (!states[data.boardId]) states[data.boardId] = { switches: {}, connected: false };
        states[data.boardId].switches[data.switch] = data.state;
        saveStates();
      }

      // Browser sends schedule
      if (data.type === "schedule") {
        let when = Date.now() + data.delayMs; // delay in ms
        let sch = {
          id: Date.now() + "_" + Math.random().toString(36).slice(2),
          boardId: data.boardId,
          switch: data.switch,
          state: data.state,
          time: when,
          createdAt: Date.now(),
          done: false
        };
        schedules.push(sch);
        saveStates();
        broadcast({ type: "schedule_added", schedule: sch });
      }
    } catch (e) {
      console.error("Invalid message", msg);
    }
  });

  ws.on("close", () => {
    Object.keys(boards).forEach((id) => {
      if (boards[id] === ws) {
        states[id].connected = false;
        saveStates();
        broadcast({ type: "status", boardId: id, connected: false });
        delete boards[id];
      }
    });
    browsers = browsers.filter((b) => b !== ws);
  });
});

app.use(express.static("public"));
server.listen(3000, () =>
  console.log("✅ Server running on http://localhost:3000")
);
