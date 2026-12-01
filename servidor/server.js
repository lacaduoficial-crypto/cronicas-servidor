// Servidor do Crônicas de um Reino: entrega o jogo (index.html) e faz as salas multijogador.
// Sem dependências. Rode:  node server.js   (porta: variável PORT, padrão 8080)
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const PORT=process.env.PORT||8080,DIR=__dirname,WF=path.join(DIR,'worlds.json');
let seeds={};try{seeds=JSON.parse(fs.readFileSync(WF,'utf8'))}catch(e){}
const saveSeeds=()=>{try{fs.writeFileSync(WF,JSON.stringify(seeds))}catch(e){}};
const rooms=new Map(),clients=new Set();let nid=1;
const srv=http.createServer((req,res)=>{
  if(req.url==='/health'){res.end('ok');return}
  fs.readFile(path.join(DIR,'index.html'),(e,b)=>{if(e){res.writeHead(404);res.end('index.html não encontrado');return}
    res.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-cache'});res.end(b)})});
/* ---- WebSocket mínimo (RFC 6455) ---- */
function frame(str){const p=Buffer.from(str),n=p.length;let h;
  if(n<126)h=Buffer.from([0x81,n]);else if(n<65536){h=Buffer.alloc(4);h[0]=0x81;h[1]=126;h.writeUInt16BE(n,2)}else{h=Buffer.alloc(10);h[0]=0x81;h[1]=127;h.writeBigUInt64BE(BigInt(n),2)}
  return Buffer.concat([h,p])}
srv.on('upgrade',(req,sock)=>{
  const k=req.headers['sec-websocket-key'];if(!k){sock.destroy();return}
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+
    crypto.createHash('sha1').update(k+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');
  sock.setNoDelay(true);
  const c={sock,id:'j'+(nid++),room:null,send:o=>{if(!sock.destroyed)sock.write(frame(JSON.stringify(o)))}};
  clients.add(c);let buf=Buffer.alloc(0),frag=[];
  sock.on('data',d=>{buf=Buffer.concat([buf,d]);
    for(;;){if(buf.length<2)return;const op=buf[0]&15,fin=buf[0]&128,masked=buf[1]&128;let len=buf[1]&127,off=2;
      if(len===126){if(buf.length<4)return;len=buf.readUInt16BE(2);off=4}else if(len===127){if(buf.length<10)return;len=Number(buf.readBigUInt64BE(2));off=10}
      if(len>1e6){sock.destroy();return}
      if(buf.length<off+(masked?4:0)+len)return;
      let p=buf.subarray(off+(masked?4:0),off+(masked?4:0)+len);
      if(masked){const m=buf.subarray(off,off+4);p=Buffer.from(p);for(let i=0;i<p.length;i++)p[i]^=m[i&3]}
      buf=buf.subarray(off+(masked?4:0)+len);
      if(op===8){sock.end();return}
      if(op===9){sock.write(Buffer.concat([Buffer.from([0x8A,p.length]),p]));continue}
      if(op===1||op===0){frag.push(p);if(fin){const s=Buffer.concat(frag).toString();frag=[];let m;try{m=JSON.parse(s)}catch(e){continue}try{onMsg(c,m)}catch(e){console.error(e)}}}}});
  const bye=()=>{if(!clients.has(c))return;clients.delete(c);leave(c)};
  sock.on('close',bye);sock.on('error',bye);
  c.send({t:'rooms',rooms:list()})});
/* ---- salas ---- */
const list=()=>[...rooms.values()].map(r=>({name:r.name,n:r.m.size,lock:!!r.pass}));
const pushList=()=>{const l=list();for(const c of clients)if(!c.room)c.send({t:'rooms',rooms:l})};
const members=r=>{const o={};for(const[id,c]of r.m)o[id]={n:c.n,lv:c.lv,ap:c.ap};return o};
function join(c,r,m){c.n=String(m.name||'Herói').slice(0,16);c.lv=+m.lv||1;c.ap=m.ap||null;c.room=r;r.m.set(c.id,c);if(!r.host)r.host=c.id;
  c.send({t:'joined',id:c.id,host:r.host,room:r.name,seed:r.seed,members:members(r)});
  for(const[id,o]of r.m)if(id!==c.id)o.send({t:'members',host:r.host,members:members(r)});pushList()}
function leave(c){const r=c.room;if(!r)return;c.room=null;r.m.delete(c.id);
  if(!r.m.size){rooms.delete(r.name)}else{if(r.host===c.id)r.host=r.m.keys().next().value;for(const o of r.m.values())o.send({t:'members',host:r.host,members:members(r)})}
  pushList()}
function onMsg(c,m){switch(m.t){
  case'list':c.send({t:'rooms',rooms:list()});break;
  case'create':{const nm=String(m.room||'').trim().slice(0,16);if(!nm)return c.send({t:'err',m:'Digite o nome da sala.'});
    if(rooms.has(nm))return c.send({t:'err',m:'Já existe uma sala com esse nome.'});
    leave(c);const seed=Number.isInteger(m.seed)?m.seed:(seeds[nm]||(Math.random()*4294967296)>>>0);
    seeds[nm]=seed;saveSeeds();const r={name:nm,pass:String(m.pass||''),seed,host:null,m:new Map()};rooms.set(nm,r);join(c,r,m);break}
  case'join':{const r=rooms.get(String(m.room||''));if(!r)return c.send({t:'err',m:'Sala não encontrada.'});
    if(r.m.size>=5)return c.send({t:'err',m:'Sala cheia (máximo de 5 jogadores).'});
    if(r.pass&&r.pass!==String(m.pass||''))return c.send({t:'err',m:'Senha incorreta.'});
    leave(c);join(c,r,m);break}
  case'leave':leave(c);c.send({t:'rooms',rooms:list()});break;
  case'r':{const r=c.room;if(!r)return;if(m.to){const o=r.m.get(m.to);if(o)o.send({t:'r',from:c.id,d:m.d})}else for(const o of r.m.values())if(o!==c)o.send({t:'r',from:c.id,d:m.d})}}}
srv.listen(PORT,()=>console.log('Crônicas de um Reino rodando na porta '+PORT));
