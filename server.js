const http=require('http'),crypto=require('crypto'),{WebSocketServer}=require('ws');
const {TURN_KEY_ID:K,TURN_API_TOKEN:T}=process.env,rooms=new Map(),MAX=8;
async function ice(){
  const stun=[{urls:'stun:stun.cloudflare.com:3478'}];
  if(!K||!T)return{iceServers:stun,turn:false};
  try{const r=await fetch(`https://rtc.live.cloudflare.com/v1/turn/keys/${K}/credentials/generate-ice-servers`,{method:'POST',headers:{Authorization:'Bearer '+T,'Content-Type':'application/json'},body:'{"ttl":86400}'});
    if(!r.ok)throw r.status;return{iceServers:(await r.json()).iceServers,turn:true}}
  catch(e){console.error('TURN',e);return{iceServers:stun,turn:false}}
}
const srv=http.createServer((q,s)=>s.end('ERNESTO RADIO server OK. TURN: '+(K&&T?'aktif':'belum diatur')));
const wss=new WebSocketServer({server:srv,maxPayload:65536});
const send=(w,m)=>w.readyState===1&&w.send(JSON.stringify(m));
const others=w=>[...(rooms.get(w.room)?.values()||[])].filter(x=>x!==w);
function leave(w){const r=rooms.get(w.room);if(!r)return;others(w).forEach(x=>send(x,{t:'left',id:w.id}));r.delete(w.id);if(!r.size)rooms.delete(w.room);w.room=null}
wss.on('connection',w=>{
  w.id=crypto.randomUUID();w.alive=true;w.on('pong',()=>w.alive=true);w.on('close',()=>leave(w));w.on('error',()=>{});
  w.on('message',async d=>{let m;try{m=JSON.parse(d)}catch{return}if(!m)return;
    if(m.t==='join'){
      leave(w);let c=String(m.code||'').toUpperCase().slice(0,6);
      if(m.create)c=crypto.randomBytes(3).toString('hex').toUpperCase();
      else if(!rooms.has(c)&&!(m.rejoin&&/^[0-9A-F]{6}$/.test(c)))return send(w,{t:'error',msg:'Room tidak ditemukan'});
      const cfg=await ice();if(w.readyState!==1)return;
      const r=rooms.get(c)||new Map();if(r.size>=MAX)return send(w,{t:'error',msg:'Room penuh (maksimal 8)'});
      rooms.set(c,r);w.room=c;w.name=String(m.name||'Anggota').slice(0,20);w.tx=false;
      r.set(w.id,w);
      send(w,{t:'joined',id:w.id,code:c,...cfg,peers:others(w).map(x=>({id:x.id,name:x.name,tx:x.tx}))});
      others(w).forEach(x=>send(x,{t:'peer',id:w.id,name:w.name}));
    }else if(m.t==='signal'){const x=rooms.get(w.room)?.get(m.to);if(x)send(x,{t:'signal',from:w.id,data:m.data})}
    else if(m.t==='tx'){w.tx=!!m.on;others(w).forEach(x=>send(x,{t:'tx',id:w.id,on:w.tx}))}
    else if(m.t==='leave')leave(w);
    else if(m.t==='ping')send(w,{t:'pong'});
  });
});
setInterval(()=>wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping()}),25000);
srv.listen(process.env.PORT||8080,()=>console.log('siap'));
