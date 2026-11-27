# Strix Live Server
Free-tier friendly Render Web Service for Strix Music Live Map, online presence, update metadata and Strix Together.

## Deploy Render
1. Push this folder to a GitHub repo.
2. Render -> New Web Service -> repo.
3. Build: `npm install` ; Start: `npm start` ; Free.
4. Copy the HTTPS service URL.

WebSocket URL: `wss://YOUR-SERVICE.onrender.com/ws`

## API
GET `/health`
GET `/api/update/latest`
GET `/api/players`
POST `/api/player/heartbeat`
POST `/api/player/offline`
POST `/api/together/create`
POST `/api/together/join`
POST `/api/together/leave`
POST `/api/together/event`

## Together events
Send event.state fields such as `playing`, `position`, `title`, `artist`, `cover`; event.action can be `PLAY`, `PAUSE`, `SEEK`, `NEXT`, `PREVIOUS`, `QUEUE_UPDATE`.

## Important
Online players and rooms are intentionally in-memory for the free MVP. A Render restart clears them. Add persistent DB later if needed.

Location is opt-in. Client should only send location when the user enabled Live Map and should preferably send rounded coordinates rather than exact home location.
