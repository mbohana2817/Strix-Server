const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const protobuf = require("protobufjs");
const cors = require("cors");
const crypto = require("crypto");

const app = express();
app.use(cors());
app.use(express.json({ limit: "256kb" }));

const PORT = Number(process.env.PORT || 3000);
const VERSION = process.env.STRIX_SERVER_VERSION || "1.2.0";
const MAX_PLAYERS = Number(process.env.MAX_PLAYERS || 500);
const PLAYER_TIMEOUT_MS = Number(process.env.PLAYER_TIMEOUT_MS || 90000);
const ROOM_TIMEOUT_MS = Number(process.env.ROOM_TIMEOUT_MS || 24 * 60 * 60 * 1000);

const players = new Map();
const rooms = new Map();
const sessions = new Map();

const ADMIN_TOKEN =
  process.env.STRIX_ADMIN_TOKEN || "Han-Admin-Admin123";

let notificationState = {
  enabled: false,
  type: "info",
  title: "",
  message: "",
  expiresAt: null,
  updatedAt: 0
};

let maintenanceState = {
  enabled: false,
  title: "Strix Music Maintenance",
  message: "",
  startsAt: null,
  endsAt: null,
  updatedAt: 0
};

let updateState = {
  version: process.env.STRIX_APP_VERSION || "1.0.0",
  versionCode: Number(process.env.STRIX_APP_VERSION_CODE || 1),
  url: process.env.STRIX_UPDATE_URL || null,
  notes: process.env.STRIX_UPDATE_NOTES || "",
  force: process.env.STRIX_FORCE_UPDATE === "true"
};

function requireAdmin(req, res, next) {
  const token =
    req.get("x-strix-admin-token") ||
    String(req.body?.adminToken || "");

  if (token !== ADMIN_TOKEN) {
    return res.status(401).json({
      ok: false,
      error: "Unauthorized"
    });
  }

  next();
}


const MESSAGE = {
  CREATE_ROOM:"create_room",
  JOIN_ROOM:"join_room",
  LEAVE_ROOM:"leave_room",
  APPROVE_JOIN:"approve_join",
  REJECT_JOIN:"reject_join",
  PLAYBACK_ACTION:"playback_action",
  BUFFER_READY:"buffer_ready",
  PING:"ping",
  REQUEST_SYNC:"request_sync",
  RECONNECT:"reconnect",

  ROOM_CREATED:"room_created",
  JOIN_REQUEST:"join_request",
  JOIN_APPROVED:"join_approved",
  JOIN_REJECTED:"join_rejected",
  USER_JOINED:"user_joined",
  USER_LEFT:"user_left",
  SYNC_PLAYBACK:"sync_playback",
  SYNC_STATE:"sync_state",
  BUFFER_COMPLETE:"buffer_complete",
  ERROR:"error",
  PONG:"pong",
  HOST_CHANGED:"host_changed",
  RECONNECTED:"reconnected",
  USER_RECONNECTED:"user_reconnected",
  USER_DISCONNECTED:"user_disconnected"
};

const rootPromise = protobuf.load(__dirname + "/listentogether.proto");

function uid() {
  return crypto.randomUUID();
}

function now() {
  return Date.now();
}

function roomCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

  for (;;) {
    let code = "";

    for (let i = 0; i < 6; i++) {
      code += chars[Math.floor(Math.random() * chars.length)];
    }

    if (!rooms.has(code)) return code;
  }
}

function safeUser(p) {
  return {
    user_id: p.userId,
    username: p.username,
    is_host: !!p.isHost,
    is_connected:
      !!p.ws && p.ws.readyState === WebSocket.OPEN
  };
}

function roomState(r) {
  return {
    room_code: r.code,
    host_id: r.hostId || "",
    users: [...r.users.values()].map(safeUser),

    current_track:
      r.state.current_track || null,

    is_playing:
      !!r.state.is_playing,

    position:
      Number(r.state.position || 0),

    last_update:
      Number(r.state.last_update || now()),

    volume:
      Number(r.state.volume ?? 1),

    queue:
      r.state.queue || [],

    revision:
      Number(r.state.revision || 0)
  };
}

function sendProto(ws, type, payloadName, payload) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;

  rootPromise.then(root => {
    const Envelope =
      root.lookupType("listentogether.Envelope");

    const Payload =
      payloadName
        ? root.lookupType("listentogether." + payloadName)
        : null;

    const bytes =
      Payload
        ? Payload.encode(
            Payload.fromObject(payload || {})
          ).finish()
        : new Uint8Array();

    const envelope =
      Envelope.encode(
        Envelope.fromObject({
          type,
          payload: bytes,
          compressed: false
        })
      ).finish();

    ws.send(envelope);
  }).catch(err => {
    console.error("protobuf send:", err.message);
  });
}

function sendError(ws, code, message) {
  sendProto(
    ws,
    MESSAGE.ERROR,
    "ErrorPayload",
    { code, message }
  );
}

function broadcast(
  room,
  type,
  payloadName,
  payload,
  exceptUserId = null
) {
  for (const user of room.users.values()) {
    if (user.userId === exceptUserId) continue;

    sendProto(
      user.ws,
      type,
      payloadName,
      payload
    );
  }
}

function touchRoom(room) {
  room.updatedAt = now();
}

function handleCreate(ws, payload) {
  const username =
    String(payload.username || "Guest")
      .slice(0, 32);

  const code = roomCode();
  const userId = uid();
  const token = uid();

  const user = {
    userId,
    username,
    ws,
    isHost: true,
    roomCode: code,
    sessionToken: token
  };

  const room = {
    code,
    hostId: userId,

    users:
      new Map([[userId, user]]),

    pending:
      new Map(),

    state: {
      current_track: null,
      is_playing: false,
      position: 0,
      last_update: now(),
      volume: 1,
      queue: [],
      revision: 0
    },

    updatedAt: now()
  };

  rooms.set(code, room);
  sessions.set(token, user);

  // IMPORTANT:
  // attach the host session to the WebSocket.
  ws._strixUser = user;

  sendProto(
    ws,
    MESSAGE.ROOM_CREATED,
    "RoomCreatedPayload",
    {
      room_code: code,
      user_id: userId,
      session_token: token
    }
  );

  console.log(
    `[Together] Room created ${code} by ${username}`
  );
}

function handleJoin(ws, payload) {
  const code =
    String(payload.room_code || "")
      .toUpperCase();

  const room = rooms.get(code);

  if (!room) {
    return sendProto(
      ws,
      MESSAGE.JOIN_REJECTED,
      "JoinRejectedPayload",
      { reason: "Room not found" }
    );
  }

  if (room.users.size >= 20) {
    return sendProto(
      ws,
      MESSAGE.JOIN_REJECTED,
      "JoinRejectedPayload",
      { reason: "Room is full" }
    );
  }

  const username =
    String(payload.username || "Guest")
      .slice(0, 32);

  const userId = uid();
  const token = uid();

  const user = {
    userId,
    username,
    ws,
    isHost: false,
    roomCode: code,
    sessionToken: token
  };

  room.pending.set(userId, user);
  sessions.set(token, user);

  const host =
    room.users.get(room.hostId);

  if (!host) {
    room.pending.delete(userId);
    sessions.delete(token);

    return sendProto(
      ws,
      MESSAGE.JOIN_REJECTED,
      "JoinRejectedPayload",
      { reason: "Host unavailable" }
    );
  }

  sendProto(
    host.ws,
    MESSAGE.JOIN_REQUEST,
    "JoinRequestPayload",
    {
      user_id: userId,
      username
    }
  );

  console.log(
    `[Together] Join request ${username} -> ${code}`
  );
}

function approveJoin(room, host, payload) {
  if (!host || host.userId !== room.hostId) {
    return sendError(
      host?.ws,
      "NOT_HOST",
      "Only host can approve users"
    );
  }

  const user =
    room.pending.get(
      payload.user_id
    );

  if (!user) {
    return sendError(
      host.ws,
      "JOIN_NOT_FOUND",
      "Join request not found"
    );
  }

  room.pending.delete(user.userId);
  room.users.set(user.userId, user);

  user.ws._strixUser = user;

  sendProto(
    user.ws,
    MESSAGE.JOIN_APPROVED,
    "JoinApprovedPayload",
    {
      room_code: room.code,
      user_id: user.userId,
      session_token: user.sessionToken,
      state: roomState(room)
    }
  );

  broadcast(
    room,
    MESSAGE.USER_JOINED,
    "UserJoinedPayload",
    {
      user_id: user.userId,
      username: user.username
    },
    user.userId
  );

  touchRoom(room);
}

function rejectJoin(room, host, payload) {
  if (!host || host.userId !== room.hostId) {
    return;
  }

  const user =
    room.pending.get(
      payload.user_id
    );

  if (!user) return;

  room.pending.delete(user.userId);
  sessions.delete(user.sessionToken);

  sendProto(
    user.ws,
    MESSAGE.JOIN_REJECTED,
    "JoinRejectedPayload",
    {
      reason:
        String(
          payload.reason ||
          "Rejected by host"
        )
    }
  );
}

function applyPlayback(room, payload, actor) {
  if (!actor || actor.userId !== room.hostId) {
    return sendError(
      actor?.ws,
      "NOT_HOST",
      "Only host can control playback"
    );
  }

  if (
    payload.track_info &&
    typeof payload.track_info === "object"
  ) {
    room.state.current_track =
      payload.track_info;
  }

  if (payload.track_id) {
    if (!room.state.current_track) {
      room.state.current_track = {
        id: payload.track_id
      };
    } else {
      room.state.current_track.id =
        payload.track_id;
    }
  }

  if (payload.action === "play") {
    room.state.is_playing = true;
  }

  if (payload.action === "pause") {
    room.state.is_playing = false;
  }

  if (
    payload.action === "seek" ||
    payload.action === "play" ||
    payload.action === "pause"
  ) {
    room.state.position =
      Number(payload.position || 0);
  }

  if (payload.action === "change_track") {
    room.state.is_playing = false;
    room.state.position =
      Number(payload.position || 0);
  }

  if (
    Array.isArray(payload.queue)
  ) {
    room.state.queue =
      payload.queue;
  }

  if (
    payload.volume != null
  ) {
    room.state.volume =
      Number(payload.volume);
  }

  room.state.last_update = now();

  room.state.revision =
    Math.max(
      Number(room.state.revision || 0) + 1,
      Number(payload.revision || 0)
    );

  const outgoing = {
    ...payload,
    server_time: now(),
    revision: room.state.revision
  };

  broadcast(
    room,
    MESSAGE.SYNC_PLAYBACK,
    "PlaybackActionPayload",
    outgoing,
    actor.userId
  );

  touchRoom(room);
}

function handleReconnect(ws, payload) {
  const token =
    String(
      payload.session_token || ""
    );

  const user =
    sessions.get(token);

  if (!user) {
    return sendError(
      ws,
      "SESSION_EXPIRED",
      "Session expired"
    );
  }

  const room =
    rooms.get(user.roomCode);

  if (!room) {
    return sendError(
      ws,
      "ROOM_GONE",
      "Room no longer exists"
    );
  }

  user.ws = ws;
  ws._strixUser = user;

  room.users.set(
    user.userId,
    user
  );

  sendProto(
    ws,
    MESSAGE.RECONNECTED,
    "ReconnectedPayload",
    {
      room_code: room.code,
      user_id: user.userId,
      state: roomState(room),
      is_host:
        user.userId === room.hostId
    }
  );

  broadcast(
    room,
    MESSAGE.USER_RECONNECTED,
    "UserReconnectedPayload",
    {
      user_id: user.userId,
      username: user.username
    },
    user.userId
  );

  touchRoom(room);
}

function leaveRoom(ws) {
  const user =
    ws._strixUser;

  if (!user) return;

  const room =
    rooms.get(user.roomCode);

  if (!room) return;

  room.users.delete(
    user.userId
  );

  room.pending.delete(
    user.userId
  );

  sessions.delete(
    user.sessionToken
  );

  broadcast(
    room,
    MESSAGE.USER_LEFT,
    "UserLeftPayload",
    {
      user_id: user.userId,
      username: user.username
    },
    user.userId
  );

  if (room.users.size === 0) {
    rooms.delete(room.code);
    return;
  }

  if (user.userId === room.hostId) {
    const next =
      room.users.values().next().value;

    room.hostId =
      next.userId;

    next.isHost = true;

    broadcast(
      room,
      MESSAGE.HOST_CHANGED,
      "HostChangedPayload",
      {
        new_host_id:
          next.userId,
        new_host_name:
          next.username
      }
    );
  }

  touchRoom(room);
}

const server =
  http.createServer(app);

const wss =
  new WebSocket.Server({
    server,
    path: "/ws",
    maxPayload: 1024 * 1024
  });

wss.on("connection", ws => {
  ws.isAlive = true;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", async data => {
    try {
      const root =
        await rootPromise;

      const Envelope =
        root.lookupType(
          "listentogether.Envelope"
        );

      const envelope =
        Envelope.decode(
          new Uint8Array(data)
        );

      const type =
        envelope.type;

      const payloadTypes = {
        create_room:
          "CreateRoomPayload",

        join_room:
          "JoinRoomPayload",

        approve_join:
          "ApproveJoinPayload",

        reject_join:
          "RejectJoinPayload",

        playback_action:
          "PlaybackActionPayload",

        ping:
          "PingPayload",

        buffer_ready:
          "BufferReadyPayload",

        reconnect:
          "ReconnectPayload"
      };

      const Payload =
        payloadTypes[type]
          ? root.lookupType(
              "listentogether." +
              payloadTypes[type]
            )
          : null;

      const payload =
        Payload
          ? Payload.toObject(
              Payload.decode(
                envelope.payload
              ),
              {
                longs: Number,
                defaults: true
              }
            )
          : {};

      if (type === "create_room") {
        return handleCreate(
          ws,
          payload
        );
      }

      if (type === "join_room") {
        return handleJoin(
          ws,
          payload
        );
      }

      if (type === "reconnect") {
        return handleReconnect(
          ws,
          payload
        );
      }

      if (type === "ping") {
        const receiveTime =
          now();

        return sendProto(
          ws,
          MESSAGE.PONG,
          "PongPayload",
          {
            client_time:
              payload.client_time,

            server_receive_time:
              receiveTime,

            server_send_time:
              now(),

            sequence:
              payload.sequence
          }
        );
      }

      const user =
        ws._strixUser;

      const room =
        user
          ? rooms.get(
              user.roomCode
            )
          : null;

      if (!room) {
        return sendError(
          ws,
          "NOT_IN_ROOM",
          "Join a room first"
        );
      }

      touchRoom(room);

      if (
        type === "approve_join"
      ) {
        return approveJoin(
          room,
          user,
          payload
        );
      }

      if (
        type === "reject_join"
      ) {
        return rejectJoin(
          room,
          user,
          payload
        );
      }

      if (
        type === "playback_action"
      ) {
        return applyPlayback(
          room,
          payload,
          user
        );
      }

      if (
        type === "request_sync"
      ) {
        return sendProto(
          ws,
          MESSAGE.SYNC_STATE,
          "SyncStatePayload",
          {
            current_track:
              room.state.current_track,

            is_playing:
              room.state.is_playing,

            position:
              room.state.position,

            last_update:
              room.state.last_update,

            queue:
              room.state.queue,

            volume:
              room.state.volume,

            revision:
              room.state.revision
          }
        );
      }

      if (
        type === "leave_room"
      ) {
        return leaveRoom(ws);
      }

      if (
        type === "buffer_ready"
      ) {
        return broadcast(
          room,
          MESSAGE.BUFFER_COMPLETE,
          "BufferCompletePayload",
          {
            track_id:
              payload.track_id
          }
        );
      }

    } catch (err) {
      console.error(
        "WS message:",
        err.message
      );

      sendError(
        ws,
        "BAD_MESSAGE",
        "Invalid protobuf message"
      );
    }
  });

  ws.on("close", () => {
    const user =
      ws._strixUser;

    if (!user) return;

    const room =
      rooms.get(
        user.roomCode
      );

    if (!room) return;

    broadcast(
      room,
      MESSAGE.USER_DISCONNECTED,
      "UserDisconnectedPayload",
      {
        user_id:
          user.userId,

        username:
          user.username
      },
      user.userId
    );

    touchRoom(room);
  });

  ws.on("error", err => {
    console.error(
      "WebSocket error:",
      err.message
    );
  });
});

app.get("/", (_, res) => {
  res.json({
    name: "Strix Live Server",
    status: "ok",
    version: VERSION
  });
});

app.get("/health", (_, res) => {
  res.json({
    ok: true,
    time: now(),
    players: players.size,
    rooms: rooms.size,
    version: VERSION
  });
});

app.get(
  "/api/update/latest",
  (_, res) => {
    res.json({
      ...updateState
    });
  }
);


app.get("/api/notification", (_, res) => {
  const n = notificationState;

  if (
    n.expiresAt &&
    Number(n.expiresAt) <= now()
  ) {
    n.enabled = false;
  }

  res.json({
    ok: true,
    notification: n
  });
});

app.post(
  "/api/admin/notification",
  requireAdmin,
  (req, res) => {
    const body = req.body || {};

    notificationState = {
      enabled:
        body.enabled !== false,

      type:
        String(body.type || "info"),

      title:
        String(body.title || "")
          .slice(0, 120),

      message:
        String(body.message || "")
          .slice(0, 1000),

      expiresAt:
        body.expiresAt
          ? Number(body.expiresAt)
          : null,

      updatedAt:
        now()
    };

    console.log(
      `[Admin] Notification updated: ${notificationState.title}`
    );

    res.json({
      ok: true,
      notification:
        notificationState
    });
  }
);

app.get("/api/maintenance", (_, res) => {
  res.json({
    ok: true,
    maintenance:
      maintenanceState
  });
});

app.post(
  "/api/admin/maintenance",
  requireAdmin,
  (req, res) => {
    const body = req.body || {};

    maintenanceState = {
      enabled:
        body.enabled === true,

      title:
        String(
          body.title ||
          "Strix Music Maintenance"
        ).slice(0, 120),

      message:
        String(
          body.message || ""
        ).slice(0, 1000),

      startsAt:
        body.startsAt
          ? Number(body.startsAt)
          : null,

      endsAt:
        body.endsAt
          ? Number(body.endsAt)
          : null,

      updatedAt:
        now()
    };

    console.log(
      `[Admin] Maintenance ${maintenanceState.enabled ? "ON" : "OFF"}`
    );

    res.json({
      ok: true,
      maintenance:
        maintenanceState
    });
  }
);

app.post(
  "/api/admin/update",
  requireAdmin,
  (req, res) => {
    const body = req.body || {};

    updateState = {
      version:
        String(
          body.version ||
          updateState.version
        ).slice(0, 32),

      versionCode:
        Number(
          body.versionCode ||
          updateState.versionCode
        ),

      url:
        body.url
          ? String(body.url).slice(0, 1000)
          : null,

      notes:
        String(
          body.notes || ""
        ).slice(0, 3000),

      force:
        body.force === true
    };

    console.log(
      `[Admin] Update published: v${updateState.version}`
    );

    res.json({
      ok: true,
      update:
        updateState
    });
  }
);

app.get(
  "/api/admin/status",
  requireAdmin,
  (_, res) => {
    res.json({
      ok: true,
      server: {
        version: VERSION,
        players: players.size,
        rooms: rooms.size,
        time: now()
      },
      notification:
        notificationState,
      maintenance:
        maintenanceState,
      update:
        updateState
    });
  }
);


app.post(
  "/api/player/heartbeat",
  (req, res) => {
    const body =
      req.body || {};

    const userId =
      String(
        body.userId || ""
      ).slice(0, 128);

    if (!userId) {
      return res.status(400)
        .json({
          ok: false,
          error:
            "userId required"
        });
    }

    if (
      players.size >= MAX_PLAYERS &&
      !players.has(userId)
    ) {
      return res.status(429)
        .json({
          ok: false,
          error:
            "player limit reached"
        });
    }

    const lat =
      Number(body.lat);

    const lng =
      Number(body.lng);

    players.set(
      userId,
      {
        userId,

        username:
          String(
            body.username ||
            "Strix User"
          ).slice(0, 32),

        playing:
          !!body.playing,

        title:
          String(
            body.title || ""
          ).slice(0, 120),

        artist:
          String(
            body.artist || ""
          ).slice(0, 120),

        cover:
          String(
            body.cover || ""
          ).slice(0, 500),

        lat:
          Number.isFinite(lat)
            ? Math.round(lat * 10000) / 10000
            : null,

        lng:
          Number.isFinite(lng)
            ? Math.round(lng * 10000) / 10000
            : null,

        lastSeen:
          now()
      }
    );

    res.json({
      ok: true,
      expiresIn:
        PLAYER_TIMEOUT_MS
    });
  }
);

app.post(
  "/api/player/offline",
  (req, res) => {
    const userId =
      String(
        (req.body || {})
          .userId || ""
      );

    players.delete(
      userId
    );

    res.json({
      ok: true
    });
  }
);

app.get(
  "/api/players",
  (_, res) => {
    res.json({
      ok: true,

      players:
        [...players.values()]
          .map(player => ({
            ...player,
            lastSeen:
              undefined
          }))
    });
  }
);

app.post(
  "/api/together/create",
  (req, res) => {
    const code =
      roomCode();

    rooms.set(
      code,
      {
        code,
        hostId: null,
        users: new Map(),
        pending: new Map(),

        state: {
          current_track: null,
          is_playing: false,
          position: 0,
          last_update: now(),
          volume: 1,
          queue: [],
          revision: 0
        },

        updatedAt:
          now()
      }
    );

    res.json({
      ok: true,
      roomCode:
        code
    });
  }
);

setInterval(() => {
  const timestamp =
    now();

  for (
    const [id, player]
    of players
  ) {
    if (
      timestamp -
        player.lastSeen >
      PLAYER_TIMEOUT_MS
    ) {
      players.delete(id);
    }
  }

  for (
    const [code, room]
    of rooms
  ) {
    if (
      timestamp -
        room.updatedAt >
      ROOM_TIMEOUT_MS
    ) {
      rooms.delete(code);
    }
  }
}, 30000);

setInterval(() => {
  for (
    const ws of wss.clients
  ) {
    if (
      ws.isAlive === false
    ) {
      ws.terminate();
      continue;
    }

    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

server.listen(
  PORT,
  () => {
    console.log(
      `Strix server listening on ${PORT} v${VERSION}`
    );
  }
);
