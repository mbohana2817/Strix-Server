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
const VERSION = process.env.STRIX_SERVER_VERSION || "1.1.0";
const MAX_PLAYERS = Number(process.env.MAX_PLAYERS || 500);
const PLAYER_TIMEOUT_MS = Number(process.env.PLAYER_TIMEOUT_MS || 90000);
const ROOM_TIMEOUT_MS = Number(process.env.ROOM_TIMEOUT_MS || 24 * 60 * 60 * 1000);

const players = new Map();
const rooms = new Map();
const sessions = new Map();

const MESSAGE = {
  CREATE_ROOM:"create_room", JOIN_ROOM:"join_room", LEAVE_ROOM:"leave_room",
  APPROVE_JOIN:"approve_join", REJECT_JOIN:"reject_join", PLAYBACK_ACTION:"playback_action",
  BUFFER_READY:"buffer_ready", KICK_USER:"kick_user", TRANSFER_HOST:"transfer_host",
  PING:"ping", CHAT:"chat", REQUEST_SYNC:"request_sync", RECONNECT:"reconnect",
  SUGGEST_TRACK:"suggest_track", APPROVE_SUGGESTION:"approve_suggestion",
  REJECT_SUGGESTION:"reject_suggestion",
  ROOM_CREATED:"room_created", JOIN_REQUEST:"join_request", JOIN_APPROVED:"join_approved",
  JOIN_REJECTED:"join_rejected", USER_JOINED:"user_joined", USER_LEFT:"user_left",
  SYNC_PLAYBACK:"sync_playback", BUFFER_WAIT:"buffer_wait", BUFFER_COMPLETE:"buffer_complete",
  ERROR:"error", PONG:"pong", HOST_CHANGED:"host_changed", KICKED:"kicked",
  SYNC_STATE:"sync_state", RECONNECTED:"reconnected", USER_RECONNECTED:"user_reconnected",
  USER_DISCONNECTED:"user_disconnected"
};

let rootPromise = protobuf.load(__dirname + "/listentogether.proto");
function uid() { return crypto.randomUUID(); }
function roomCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  for (;;) {
    let s=""; for(let i=0;i<6;i++) s += chars[Math.floor(Math.random()*chars.length)];
    if(!rooms.has(s)) return s;
  }
}
function now(){ return Date.now(); }
function safeUser(p) {
  return { user_id:p.userId, username:p.username, is_host:p.isHost, is_connected:!!p.ws && p.ws.readyState===WebSocket.OPEN };
}
function roomState(r) {
  return {
    room_code:r.code, host_id:r.hostId,
    users:[...r.users.values()].map(safeUser),
    current_track:r.state.current_track || null,
    is_playing:!!r.state.is_playing,
    position:Number(r.state.position||0),
    last_update:Number(r.state.last_update||now()),
    volume:Number(r.state.volume ?? 1),
    queue:r.state.queue || [],
    revision:Number(r.state.revision||0)
  };
}
function sendProto(ws, type, payloadName, payload) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  rootPromise.then(root => {
    const Envelope=root.lookupType("listentogether.Envelope");
    const Payload=payloadName ? root.lookupType("listentogether."+payloadName) : null;
    const bytes=Payload ? Payload.encode(Payload.fromObject(payload || {})).finish() : new Uint8Array();
    const env=Envelope.encode(Envelope.fromObject({type,payload:bytes,compressed:false})).finish();
    ws.send(env);
  }).catch(err=>console.error("protobuf send:",err.message));
}
function sendError(ws, code, message){ sendProto(ws,MESSAGE.ERROR,"ErrorPayload",{code,message}); }
function broadcast(r,type,payloadName,payload,exceptUserId=null){
  for(const p of r.users.values()) if(p.userId!==exceptUserId) sendProto(p.ws,type,payloadName,payload);
}
function makeState(r){ return roomState(r); }

function touchRoom(r){ r.updatedAt=now(); }

function handleCreate(ws,payload){
  const username=String(payload.username||"Guest").slice(0,32);
  const code=roomCode(), userId=uid(), token=uid();
  const p={userId,username,ws,isHost:true,roomCode:code,sessionToken:token};
  const r={code,hostId:userId,users:new Map([[userId,p]]),state:{current_track:null,is_playing:false,position:0,last_update:now(),volume:1,queue:[],revision:0},pending:new Map(),updatedAt:now()};
  rooms.set(code,r); sessions.set(token,p);
  sendProto(ws,MESSAGE.ROOM_CREATED,"RoomCreatedPayload",{room_code:code,user_id:userId,session_token:token});
}
function handleJoin(ws,payload){
  const code=String(payload.room_code||"").toUpperCase();
  const r=rooms.get(code);
  if(!r){ sendProto(ws,MESSAGE.JOIN_REJECTED,"JoinRejectedPayload",{reason:"Room not found"}); return; }
  if(r.users.size>=20){ sendProto(ws,MESSAGE.JOIN_REJECTED,"JoinRejectedPayload",{reason:"Room is full"}); return; }
  const username=String(payload.username||"Guest").slice(0,32), userId=uid(), token=uid();
  const p={userId,username,ws,isHost:false,roomCode:code,sessionToken:token};
  // Current client expects approval flow. Keep join pending until host approves.
  r.pending.set(userId,p); sessions.set(token,p);
  const host=r.users.get(r.hostId);
  if(!host){ sendProto(ws,MESSAGE.JOIN_REJECTED,"JoinRejectedPayload",{reason:"Host unavailable"}); return; }
  sendProto(host.ws,MESSAGE.JOIN_REQUEST,"JoinRequestPayload",{user_id:userId,username});
}
function approveJoin(r,host,payload){
  const p=r.pending.get(payload.user_id);
  if(!p){ sendError(host.ws,"JOIN_NOT_FOUND","Join request not found"); return; }
  r.pending.delete(p.userId); r.users.set(p.userId,p); p.ws._strixUser=p;
  sendProto(p.ws,MESSAGE.JOIN_APPROVED,"JoinApprovedPayload",{room_code:r.code,user_id:p.userId,session_token:p.sessionToken,state:makeState(r)});
  broadcast(r,MESSAGE.USER_JOINED,"UserJoinedPayload",{user_id:p.userId,username:p.username},p.userId);
}
function rejectJoin(r,host,payload){
  const p=r.pending.get(payload.user_id);
  if(!p) return;
  r.pending.delete(p.userId); sessions.delete(p.sessionToken);
  sendProto(p.ws,MESSAGE.JOIN_REJECTED,"JoinRejectedPayload",{reason:String(payload.reason||"Rejected by host")});
}
function applyPlayback(r,payload,actor){
  if(actor.userId!==r.hostId) return;
  r.state.current_track=payload.track_info || r.state.current_track;
  if(payload.track_id) {
    if(r.state.current_track) r.state.current_track.id=payload.track_id;
  }
  if(payload.action==="play") r.state.is_playing=true;
  if(payload.action==="pause") r.state.is_playing=false;
  if(payload.action==="seek") r.state.position=Number(payload.position||0);
  if(payload.position!=null && ["play","pause","seek","change_track"].includes(payload.action)) r.state.position=Number(payload.position||0);
  if(payload.action==="change_track") r.state.is_playing=false;
  if(payload.queue && payload.queue.length) r.state.queue=payload.queue;
  if(payload.volume!=null) r.state.volume=Number(payload.volume);
  r.state.last_update=Number(payload.server_time||now());
  r.state.revision=Math.max(Number(r.state.revision||0)+1,Number(payload.revision||0));
  const out={...payload,server_time:now(),revision:r.state.revision,captured_at_server_time:Number(payload.captured_at_server_time||now())};
  broadcast(r,MESSAGE.SYNC_PLAYBACK,"PlaybackActionPayload",out,actor.userId);
}
function handleReconnect(ws,payload){
  const p=sessions.get(String(payload.session_token||""));
  if(!p){ sendError(ws,"SESSION_EXPIRED","Session expired"); return; }
  const r=rooms.get(p.roomCode);
  if(!r){ sendError(ws,"ROOM_GONE","Room no longer exists"); return; }
  p.ws=ws; ws._strixUser=p; r.users.set(p.userId,p);
  sendProto(ws,MESSAGE.RECONNECTED,"ReconnectedPayload",{room_code:r.code,user_id:p.userId,state:makeState(r),is_host:p.isHost});
  broadcast(r,MESSAGE.USER_RECONNECTED,"UserReconnectedPayload",{user_id:p.userId,username:p.username},p.userId);
}
function leave(ws){
  const p=ws._strixUser; if(!p) return;
  const r=rooms.get(p.roomCode); if(!r) return;
  r.users.delete(p.userId); r.pending.delete(p.userId); sessions.delete(p.sessionToken);
  broadcast(r,MESSAGE.USER_LEFT,"UserLeftPayload",{user_id:p.userId,username:p.username},p.userId);
  if(r.users.size===0){ rooms.delete(r.code); return; }
  if(p.userId===r.hostId){
    const next=r.users.values().next().value;
    r.hostId=next.userId; next.isHost=true;
    broadcast(r,MESSAGE.HOST_CHANGED,"HostChangedPayload",{new_host_id:next.userId,new_host_name:next.username});
  }
  touchRoom(r);
}

const server=http.createServer(app);
const wss=new WebSocket.Server({server,path:"/ws",maxPayload:1024*1024});
wss.on("connection",(ws)=>{
  ws.isAlive=true;
  ws.on("pong",()=>ws.isAlive=true);
  ws.on("message",async data=>{
    try{
      const root=await rootPromise;
      const Envelope=root.lookupType("listentogether.Envelope");
      const env=Envelope.decode(new Uint8Array(data));
      const type=env.type;
      const map={
        create_room:"CreateRoomPayload",join_room:"JoinRoomPayload",approve_join:"ApproveJoinPayload",
        reject_join:"RejectJoinPayload",playback_action:"PlaybackActionPayload",ping:"PingPayload",
        buffer_ready:"BufferReadyPayload",kick_user:"KickUserPayload",transfer_host:"TransferHostPayload",
        reconnect:"ReconnectPayload",suggest_track:"SuggestTrackPayload",approve_suggestion:"ApproveSuggestionPayload",
        reject_suggestion:"RejectSuggestionPayload"
      };
      const Payload=map[type] ? root.lookupType("listentogether."+map[type]) : null;
      const payload=Payload ? Payload.toObject(Payload.decode(env.payload),{longs:Number,defaults:true}) : {};
      if(type==="create_room") return handleCreate(ws,payload);
      if(type==="join_room") return handleJoin(ws,payload);
      if(type==="reconnect") return handleReconnect(ws,payload);
      if(type==="ping") return sendProto(ws,MESSAGE.PONG,"PongPayload",{client_time:payload.client_time,server_receive_time:now(),server_send_time:now(),sequence:payload.sequence});
      const p=ws._strixUser, r=p&&rooms.get(p.roomCode);
      if(!r){ return sendError(ws,"NOT_IN_ROOM","Join a room first"); }
      touchRoom(r);
      if(type==="approve_join") return approveJoin(r,p,payload);
      if(type==="reject_join") return rejectJoin(r,p,payload);
      if(type==="playback_action") return applyPlayback(r,payload,p);
      if(type==="request_sync") return sendProto(ws,MESSAGE.SYNC_STATE,"SyncStatePayload",makeState(r));
      if(type==="leave_room") return leave(ws);
      if(type==="buffer_ready") return broadcast(r,MESSAGE.BUFFER_COMPLETE,"BufferCompletePayload",{track_id:payload.track_id});
    }catch(err){ console.error("ws message:",err); sendError(ws,"BAD_MESSAGE","Invalid protobuf message"); }
  });
  ws.on("close",()=>{ const p=ws._strixUser; if(p) broadcast(rooms.get(p.roomCode)||{users:new Map()},MESSAGE.USER_DISCONNECTED,"UserDisconnectedPayload",{user_id:p.userId,username:p.username},p.userId); });
  ws.on("error",()=>{});
});

app.get("/",(_,res)=>res.json({name:"Strix Live Server",status:"ok",version:VERSION}));
app.get("/health",(_,res)=>res.json({ok:true,time:now(),players:players.size,rooms:rooms.size,version:VERSION}));
app.get("/api/update/latest",(_,res)=>res.json({
  version:process.env.STRIX_APP_VERSION||"1.0.0",
  versionCode:Number(process.env.STRIX_APP_VERSION_CODE||1),
  url:process.env.STRIX_UPDATE_URL||null,
  notes:process.env.STRIX_UPDATE_NOTES||"",
  force:Boolean(process.env.STRIX_FORCE_UPDATE==="true")
}));
app.post("/api/player/heartbeat",(req,res)=>{
  const b=req.body||{}, userId=String(b.userId||"").slice(0,128);
  if(!userId) return res.status(400).json({ok:false,error:"userId required"});
  if(players.size>=MAX_PLAYERS && !players.has(userId)) return res.status(429).json({ok:false,error:"player limit reached"});
  const lat=Number(b.lat), lng=Number(b.lng);
  players.set(userId,{userId,username:String(b.username||"Strix User").slice(0,32),playing:!!b.playing,title:String(b.title||"").slice(0,120),artist:String(b.artist||"").slice(0,120),cover:String(b.cover||"").slice(0,500),lat:Number.isFinite(lat)?Math.round(lat*10000)/10000:null,lng:Number.isFinite(lng)?Math.round(lng*10000)/10000:null,lastSeen:now()});
  res.json({ok:true,expiresIn:PLAYER_TIMEOUT_MS});
});
app.post("/api/player/offline",(req,res)=>{ const id=String((req.body||{}).userId||""); players.delete(id); res.json({ok:true}); });
app.get("/api/players",(_,res)=>res.json({ok:true,players:[...players.values()].map(p=>({...p,lastSeen:undefined}))}));
app.post("/api/together/create",(req,res)=>{ const code=roomCode(); rooms.set(code,{code,hostId:null,users:new Map(),pending:new Map(),state:{current_track:null,is_playing:false,position:0,last_update:now(),volume:1,queue:[],revision:0},updatedAt:now()}); res.json({ok:true,roomCode:code}); });
setInterval(()=>{ const t=now(); for(const [id,p] of players) if(t-p.lastSeen>PLAYER_TIMEOUT_MS) players.delete(id); for(const [c,r] of rooms) if(t-r.updatedAt>ROOM_TIMEOUT_MS) rooms.delete(c); },30000);
server.listen(PORT,()=>console.log(`Strix server listening on ${PORT}`));
