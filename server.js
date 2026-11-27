import express from 'express';
import cors from 'cors';
import { WebSocketServer } from 'ws';
import crypto from 'node:crypto';

const app=express(); app.use(cors()); app.use(express.json({limit:'32kb'}));
const PORT=process.env.PORT||3000;
const UPDATE_VERSION=process.env.UPDATE_VERSION||'1.0.0';
const UPDATE_URL=process.env.UPDATE_URL||'';
const UPDATE_NOTES=process.env.UPDATE_NOTES||'Strix Music update';
const MIN_APP_VERSION=process.env.MIN_APP_VERSION||'1.0.0';
const players=new Map(), rooms=new Map();
const onlineMs=90000;
const code=()=>crypto.randomBytes(4).toString('hex').toUpperCase().slice(0,6);
const now=()=>Date.now();
function clean(){for(const [id,p] of players)if(now()-p.lastSeen>onlineMs)players.delete(id);for(const [c,r] of rooms)if(now()-r.lastActivity>6*60*60e3)rooms.delete(c)}
setInterval(clean,30000);
app.get('/',(_,res)=>res.json({name:'Strix Live Server',status:'ok',version:'1.0.0'}));
app.get('/health',(_,res)=>res.json({ok:true,time:now(),players:players.size,rooms:rooms.size}));
app.get('/api/update/latest',(_,res)=>res.json({version:UPDATE_VERSION,minVersion:MIN_APP_VERSION,url:UPDATE_URL,notes:UPDATE_NOTES,required:false}));
app.get('/api/players',(_,res)=>res.json([...players.values()].map(p=>({id:p.id,name:p.name,lat:p.lat,lng:p.lng,playing:p.playing,title:p.title,artist:p.artist,cover:p.cover,lastSeen:p.lastSeen}))));
app.post('/api/player/heartbeat',(req,res)=>{const b=req.body||{};if(!b.id)return res.status(400).json({error:'id required'});const p={id:String(b.id),name:String(b.name||'Strix User').slice(0,40),lat:Number(b.lat)||0,lng:Number(b.lng)||0,playing:!!b.playing,title:String(b.title||'').slice(0,120),artist:String(b.artist||'').slice(0,80),cover:String(b.cover||'').slice(0,500),lastSeen:now()};players.set(p.id,p);broadcast({type:'PLAYER_UPDATE',player:p});res.json({ok:true,expiresIn:onlineMs})});
app.post('/api/player/offline',(req,res)=>{const id=String(req.body?.id||'');if(id){players.delete(id);broadcast({type:'PLAYER_OFFLINE',id})}res.json({ok:true})});
function broadcast(msg,except){const s=JSON.stringify(msg);for(const c of wss.clients)if(c!==except&&c.readyState===1)c.send(s)}
app.post('/api/together/create',(req,res)=>{const owner=String(req.body?.userId||'');if(!owner)return res.status(400).json({error:'userId required'});let c;do c=code();while(rooms.has(c));rooms.set(c,{code:c,owner,members:new Set([owner]),state:{playing:false,position:0,title:'',artist:'',cover:'',updatedAt:now()},lastActivity:now()});res.json({ok:true,code:c,state:rooms.get(c).state})});
app.post('/api/together/join',(req,res)=>{const c=String(req.body?.code||'').toUpperCase(),id=String(req.body?.userId||'');const r=rooms.get(c);if(!r||!id)return res.status(404).json({error:'room not found'});r.members.add(id);r.lastActivity=now();broadcast({type:'ROOM_MEMBER',code:c,userId:id},null);res.json({ok:true,code:c,state:r.state,members:[...r.members]})});
app.post('/api/together/leave',(req,res)=>{const c=String(req.body?.code||'').toUpperCase(),id=String(req.body?.userId||''),r=rooms.get(c);if(r){r.members.delete(id);r.lastActivity=now();if(!r.members.size)rooms.delete(c)}res.json({ok:true})});
app.post('/api/together/event',(req,res)=>{const c=String(req.body?.code||'').toUpperCase(),id=String(req.body?.userId||''),r=rooms.get(c);if(!r||!r.members.has(id))return res.status(403).json({error:'not a room member'});const e=req.body?.event||{};r.state={...r.state,...(e.state||{}),updatedAt:now()};r.lastActivity=now();broadcast({type:'ROOM_EVENT',code:c,from:id,event:e,state:r.state});res.json({ok:true,state:r.state})});
const server=app.listen(PORT,()=>console.log(`Strix server listening on ${PORT}`));
const wss=new WebSocketServer({server,path:'/ws'});
wss.on('connection',(ws,req)=>{const u=new URL(req.url,'http://localhost');const room=u.searchParams.get('room')?.toUpperCase();const userId=u.searchParams.get('userId');ws._room=room;ws._userId=userId;ws.send(JSON.stringify({type:'HELLO',serverTime:now()}));if(room&&rooms.has(room))ws.send(JSON.stringify({type:'ROOM_STATE',code:room,state:rooms.get(room).state,members:[...rooms.get(room).members]}));ws.on('message',raw=>{try{const m=JSON.parse(raw);if(m.type==='PING')ws.send(JSON.stringify({type:'PONG',serverTime:now()}));if(m.type==='ROOM_EVENT'&&room&&userId){const r=rooms.get(room);if(r?.members.has(userId)){r.state={...r.state,...(m.event?.state||{}),updatedAt:now()};r.lastActivity=now();broadcast({type:'ROOM_EVENT',code:room,from:userId,event:m.event,state:r.state},ws)}}}catch{}})});
