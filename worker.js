import { DurableObject } from 'cloudflare:workers';

const ORIGINS = new Set(['https://wesleymuseum.pages.dev', 'https://weslet-multiplayer.ashton-sy.workers.dev']);
const MAX_PLAYERS = 8;
const json = (body, status = 200) => Response.json(body, {status, headers:{'Cache-Control':'no-store'}});
const clean = (value, max) => typeof value === 'string' ? value.replace(/[\u0000-\u001f\u007f]/g,'').trim().slice(0,max) : '';
const send = (socket, payload) => { try { socket.send(JSON.stringify(payload)); } catch {} };
const validNum = n => typeof n === 'number' && Number.isFinite(n) && Math.abs(n) <= 10000;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/' || url.pathname === '/health') {
      return json({service:'Wesley Museum Multiplayer', status:'online', protocol:1, maxPlayers:MAX_PLAYERS});
    }
    const roomMatch = /^\/room\/([A-Z0-9]{8,16})$/i.exec(url.pathname);
    if (!roomMatch) return json({error:'Not found'},404);
    if (request.method !== 'GET' || request.headers.get('Upgrade')?.toLowerCase() !== 'websocket') return json({error:'WebSocket required'},426);
    if (!ORIGINS.has(request.headers.get('Origin'))) return json({error:'Origin not allowed'},403);
    const id = env.ROOMS.idFromName(roomMatch[1].toUpperCase());
    return env.ROOMS.get(id).fetch(request);
  }
};

export class MuseumRoom extends DurableObject {
  peers(except) { return this.ctx.getWebSockets().filter(s => s !== except && s.readyState === 1); }
  broadcast(message, except) { for (const s of this.peers(except)) send(s,message); }
  async fetch(request) {
    if (this.peers().length >= MAX_PLAYERS) return json({error:'Room full'},409);
    const [client, server] = Object.values(new WebSocketPair());
    const name = clean(new URL(request.url).searchParams.get('name'),24) || 'Visitor';
    const player = {id:crypto.randomUUID(), name, position:null, lastMove:0, lastChat:0};
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment(player);
    const others = this.peers(server).map(s=>s.deserializeAttachment()).filter(Boolean).map(p=>({id:p.id,name:p.name,position:p.position}));
    send(server,{type:'welcome',id:player.id,players:others,maxPlayers:MAX_PLAYERS});
    this.broadcast({type:'join',player:{id:player.id,name,position:null}},server);
    return new Response(null,{status:101,webSocket:client});
  }
  webSocketMessage(socket,message) {
    if (typeof message !== 'string' || message.length > 2048) return;
    let m; try {m=JSON.parse(message);} catch {return;}
    if (!m || typeof m !== 'object') return;
    const p=socket.deserializeAttachment(); if(!p)return;
    const now=Date.now();
    if (m.type==='move') {
      if(now-p.lastMove<90 || ![m.x,m.y,m.z,m.yaw].every(validNum))return;
      p.position={x:m.x,y:m.y,z:m.z,yaw:m.yaw}; p.lastMove=now;
      socket.serializeAttachment(p);
      this.broadcast({type:'move',id:p.id,...p.position},socket);
    } else if (m.type==='chat') {
      const text=clean(m.text,200); if(!text || now-p.lastChat<1000)return;
      p.lastChat=now; socket.serializeAttachment(p);
      this.broadcast({type:'chat',id:p.id,name:p.name,text});
    } else if(m.type==='ping') send(socket,{type:'pong'});
  }
  webSocketClose(socket,code,reason,wasClean) {
    const p=socket.deserializeAttachment();
    if(p)this.broadcast({type:'leave',id:p.id},socket);
    try{socket.close(1000,'Closed');}catch{}
  }
  webSocketError(socket,error) {
    try{socket.close(1011,'Connection error');}catch{}
  }
}
