'use strict';
/* BATTLE ARENA — servidor multiplayer (Node.js >= 18, SEM dependências).
   WebSocket (RFC 6455) implementado à mão: basta `node server.js`. */
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const E=process.env,PORT=+E.PORT||3000,DATA=E.DATA_FILE||path.join(__dirname,'data.json'),PUB=path.join(__dirname,'public');
const T={buy:+E.BUY_TIME||15,live:+E.ROUND_TIME||90,end:+E.END_TIME||4,cd:+E.COUNTDOWN||20,reset:+E.RESET_TIME||12,grace:+E.GRACE||40};
const MAXP={br:Math.min(50,+E.MAX_BR||20),cs:8,tr:8},MIN={br:2,cs:2,tr:1};
const W=[{d:18,r:70,rt:.35,p:1},{d:14,r:100,rt:.11,p:1},{d:9,r:55,rt:.07,p:1},{d:10,r:28,rt:.8,p:6},{d:70,r:220,rt:1.2,p:1},{d:12,r:110,rt:.09,p:1}];
const PRICE={0:500,1:1600,2:1300,3:1500,4:2500,5:2200,ar:650,hm:350,med:400};
const now=()=>Date.now(),rnd=n=>crypto.randomInt(n),clamp=(v,max,min=0)=>Math.max(min,Math.min(max,+v||0));
const sane=(s,n)=>String(s||'').replace(/[^\p{L}\p{N} _.\-]/gu,'').trim().slice(0,n);
/* ---------- banco de dados (arquivo JSON; Supabase opcional) ---------- */
let DB={users:{}},TOK={},dirty=new Set();
function load(){try{DB=JSON.parse(fs.readFileSync(DATA,'utf8'))}catch(e){DB={users:{}}}TOK={};for(const id in DB.users)TOK[DB.users[id].tok]=DB.users[id]}
const touch=u=>dirty.add(u.id),SBU=E.SUPABASE_URL,SBK=E.SUPABASE_SERVICE_KEY,sbh={apikey:SBK,Authorization:'Bearer '+SBK,'Content-Type':'application/json'};
async function sbLoad(){const r=await fetch(SBU+'/rest/v1/players?select=id,data',{headers:sbh});if(!r.ok)throw new Error('Supabase '+r.status);for(const row of await r.json())DB.users[row.id]=row.data;TOK={};for(const id in DB.users)TOK[DB.users[id].tok]=DB.users[id]}
async function flush(){if(!dirty.size)return;const ids=[...dirty];dirty.clear();try{fs.writeFileSync(DATA+'.tmp',JSON.stringify(DB));fs.renameSync(DATA+'.tmp',DATA)}catch(e){console.error('save',e.message)}
 if(SBU&&SBK)try{await fetch(SBU+'/rest/v1/players?on_conflict=id',{method:'POST',headers:{...sbh,Prefer:'resolution=merge-duplicates'},body:JSON.stringify(ids.map(id=>({id,data:DB.users[id]})))})}catch(e){console.error('supabase',e.message)}}
function newUser(nick,p){p=p||{};let id;do{id=String(100000+rnd(900000))}while(DB.users[id]);
 const u={id,tok:crypto.randomBytes(16).toString('hex'),nick:sane(nick,14)||'Jogador',xp:clamp(p.xp,5e5),coins:clamp(p.coins,1e6),w:clamp(p.w,1e5),k:clamp(p.k,1e5),g:clamp(p.g,1e5),h:[],fr:[],rq:[],cr:now()};
 DB.users[id]=u;TOK[u.tok]=u;touch(u);return u}
const pubU=u=>({id:u.id,nick:u.nick,xp:u.xp,coins:u.coins,w:u.w,k:u.k,g:u.g,h:u.h});
/* ---------- WebSocket ---------- */
const on=new Map(),rooms=new Map();let MID=0;
function frame(c,op,pl){const n=pl.length,h=n<126?Buffer.from([128|op,n]):n<65536?Buffer.from([128|op,126,n>>8,n&255]):(()=>{const b=Buffer.alloc(10);b[0]=128|op;b[1]=127;b.writeBigUInt64BE(BigInt(n),2);return b})();if(c.sock.writable)c.sock.write(Buffer.concat([h,pl]))}
const send=(c,o)=>{if(c&&c.sock)frame(c,1,Buffer.from(JSON.stringify(o)))};
function parse(c,d){c.buf=c.buf.length?Buffer.concat([c.buf,d]):d;
 for(;;){const b=c.buf;if(b.length<2)return;const op=b[0]&15,fin=b[0]&128,mk=b[1]&128;let n=b[1]&127,o=2;
  if(n==126){if(b.length<4)return;n=b.readUInt16BE(2);o=4}else if(n==127){if(b.length<10)return;n=Number(b.readBigUInt64BE(2));o=10}
  if(n>65536||!mk){c.sock.destroy();return}if(b.length<o+4+n)return;
  const k=b.subarray(o,o+4),pl=Buffer.allocUnsafe(n);for(let i=0;i<n;i++)pl[i]=b[o+4+i]^k[i&3];c.buf=b.subarray(o+4+n);c.alive=true;
  if(op==8){c.sock.end();return}if(op==9){frame(c,10,pl);continue}if(op==10)continue;
  if(op==1||op==0){if(op==1)c.fr=[];c.fr.push(pl);if(fin){const s=Buffer.concat(c.fr).toString();c.fr=[];handle(c,s)}}}}
/* ---------- salas ---------- */
const CODE='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function mkRoom(mode,pub){let code;do{code=Array.from({length:6},()=>CODE[rnd(CODE.length)]).join('')}while(rooms.has(code));
 const r={code,mode,pub,host:null,pl:new Map(),st:'lobby',cd:0,seed:0,mid:0,t0:0,el:0,last:null,n0:0,cs:null,ov:0};rooms.set(code,r);return r}
const members=r=>[...r.pl.values()],alive=r=>members(r).filter(p=>p.alive);
const cast=(r,o,but)=>{for(const p of r.pl.values())if(p.conn&&p!==but)send(p.conn,o)};
const rinfo=r=>({t:'room',code:r.code,mode:r.mode,pub:r.pub,host:r.host,st:r.st,max:MAXP[r.mode],cd:Math.max(0,Math.ceil(r.cd)),players:members(r).map(p=>({id:p.id,nick:p.nick,ch:p.ch,team:p.team,ready:p.ready,on:!p.off,host:p.id===r.host}))});
const bc=r=>cast(r,rinfo(r));
const fl=p=>p.u.fr.map(id=>{const f=DB.users[id];if(!f)return null;const c=on.get(id),rm=c&&c.room;return{id,nick:f.nick,on:!!c,room:rm&&rm.st==='lobby'?rm.code:null,mode:rm?rm.mode:null}}).filter(Boolean);
function pushF(u){const c=on.get(u.id);if(c)send(c,{t:'friends',n:on.size,list:fl({u}),rq:u.rq.map(id=>DB.users[id]&&{id,nick:DB.users[id].nick}).filter(Boolean)})}
const notifyF=u=>{for(const id of u.fr)if(DB.users[id])pushF(DB.users[id])};
function joinRoom(c,r,cos){if(c.room)leaveRoom(c);if(r.st!=='lobby')return send(c,{t:'err',m:'Partida já começou'});if(r.pl.size>=MAXP[r.mode])return send(c,{t:'err',m:'Sala cheia'});
 cos=cos||{};const bl=members(r).filter(p=>p.team===0).length,rd=members(r).length-bl;
 const p={id:c.u.id,u:c.u,nick:c.u.nick,conn:c,ch:clamp(cos.ch,3),pet:clamp(cos.pet,3),gs:clamp(cos.gs,2),team:r.mode==='cs'?(bl<=rd?0:1):0,ready:false,off:0,x:0,y:0,z:0,yaw:0,pit:0,fl:0,w:0,mg:0,hp:100,ap:0,hm:0,med:0,alive:false,k:0,d:0,m:0,own:new Set([0]),ls:0,lt:0,lh:0,pl:0};
 r.pl.set(p.id,p);if(!r.host)r.host=p.id;c.room=r;bc(r);notifyF(c.u);autoCd(r)}
function leaveRoom(c){const r=c.room;if(!r)return;c.room=null;const p=r.pl.get(c.u.id);if(!p)return;
 if(r.st==='play'){p.alive=false;p.left=true;die(r,p,null,-1,true)}r.pl.delete(p.id);
 if(!r.pl.size){rooms.delete(r.code);return}if(r.host===p.id)r.host=[...r.pl.keys()][0];if(r.st==='play')chk(r);bc(r);notifyF(c.u);autoCd(r)}
const okStart=r=>{const m=members(r),bl=m.filter(p=>p.team===0).length;return m.length>=MIN[r.mode]&&(r.mode!=='cs'||(bl>0&&m.length-bl>0))};
function autoCd(r){if(r.st!=='lobby'||!r.pub)return;if(okStart(r)){if(!r.cd)r.cd=T.cd}else r.cd=0}
/* ---------- início da partida ---------- */
function spawnCS(r){const s=r.cs.r>3?-1:1,sl=[0,0];for(const p of members(r)){if(p.left)continue;const i=sl[p.team]++;p.x=(p.team?33:-33)*s;p.z=[-9,-3,3,9,-6,0,6,12][i%8];p.y=0;p.yaw=p.team?Math.PI/2:-Math.PI/2;
 if(!p.alive||p.dead){p.own=new Set([0]);p.ap=0;p.hm=0;p.med=0}p.alive=true;p.hp=100;p.lt=0;p.dead=false;
 send(p.conn,{t:'spawn',x:p.x,y:0,z:p.z,yaw:p.yaw,hp:100,own:[...p.own],ap:p.ap,hm:p.hm,med:p.med,m:p.m})}}
function begin(r){r.st='play';r.mid=++MID;r.seed=rnd(2147483647);r.t0=now();r.el=0;r.last=null;r.cs=null;const m=members(r).filter(p=>p.conn&&!p.off);for(const p of r.pl.values())if(!m.includes(p)){r.pl.delete(p.id)}
 r.n0=m.length;r.cd=0;let i=0;for(const p of m){p.alive=true;p.hp=100;p.ap=0;p.hm=0;p.med=0;p.k=0;p.d=0;p.m=800;p.own=new Set([0]);p.lt=0;p.left=false;p.dead=false;p.ready=false;
  if(r.mode==='br'){const a=Math.PI*2*i/m.length;p.x=Math.sin(a)*70;p.z=Math.cos(a)*70;p.y=45}else if(r.mode==='tr'){p.x=rnd(40)-20;p.z=rnd(40)-20;p.y=0}i++}
 if(r.mode==='cs'){r.cs={r:1,a:0,b:0,ph:'buy',t:T.buy};}
 for(const p of m)send(p.conn,startMsg(r,p));if(r.mode==='cs')spawnCS(r);bc(r)}
const startMsg=(r,me)=>({t:'start',mode:r.mode,code:r.code,mid:r.mid,seed:r.seed,you:me.id,hp:me.hp,x:me.x,y:me.y,z:me.z,al:me.alive,m:me.m,own:[...me.own],cs:r.cs&&{r:r.cs.r,a:r.cs.a,b:r.cs.b,ph:r.cs.ph,t:Math.ceil(r.cs.t)},players:members(r).map(p=>({id:p.id,nick:p.nick,ch:p.ch,pet:p.pet,gs:p.gs,team:p.team,x:p.x,y:p.y,z:p.z,al:p.alive}))});
/* ---------- combate ---------- */
function hurt(r,v,a,dmg,w){if(!v.alive||dmg<=0)return;if(r.mode==='cs'&&v.hm)dmg*=.85;if(v.ap>0){const x=Math.min(v.ap,dmg*.6);v.ap-=x;dmg-=x}v.hp-=dmg;
 cast(r,{t:'hit',v:v.id,a:a?a.id:0,hp:Math.max(0,Math.round(v.hp)),ap:Math.round(v.ap),w});if(v.hp<=0)die(r,v,a,w)}
function die(r,v,a,w,quiet){v.alive=false;v.hp=0;v.d++;if(a&&a!==v){a.k++;if(r.mode==='cs'){a.m+=300;if(a.conn)send(a.conn,{t:'ms',m:a.m,own:[...a.own],ap:a.ap,hm:a.hm,med:a.med})}}r.last=v;v.pl=alive(r).length+1;
 if(!quiet)cast(r,{t:'kill',v:v.id,a:a?a.id:0,w,nv:v.nick,na:a?a.nick:''});if(r.mode==='tr'&&!quiet)v.rt=now()+3000;if(r.st==='play'&&!quiet)chk(r)}
function chk(r){if(r.st!=='play')return;if(r.mode==='br'){const al=alive(r);if(r.n0>=2&&al.length<=1)over(r,al[0]||r.last)}
 else if(r.mode==='cs'&&r.cs.ph==='live'){const m=members(r),A=m.filter(p=>p.team===0&&p.alive).length,B=m.filter(p=>p.team===1&&p.alive).length;if(!A||!B)endRound(r,!A&&!B?-1:A?0:1)}
 else if(r.mode==='tr'&&!members(r).length)r.st='over'}
function shot(r,p,m){const w=m.w|0;if(!W[w]||!p.alive||r.st!=='play'||(r.mode==='cs'&&(r.cs.ph!=='live'||!p.own.has(w))))return;
 const t=now();if(t-p.ls<W[w].rt*800)return;p.ls=t;const o=Array.isArray(m.o)?m.o.map(Number):[p.x,p.y+1.6,p.z];if(o.some(isNaN)||Math.hypot(o[0]-p.x,o[2]-p.z)>5||Math.abs(o[1]-p.y-1.6)>4)return;
 const rays=(Array.isArray(m.d)&&Array.isArray(m.d[0])?m.d:[m.d]).slice(0,W[w].p),blk=m.b>0?+m.b:1e9,tg=members(r).filter(q=>q!==p&&q.alive&&!(r.mode==='cs'&&q.team===p.team));let first=null,hitId=0;
 for(const d0 of rays){let d=d0.map(Number);const L=Math.hypot(...d);if(!L||d.some(isNaN))continue;d=d.map(x=>x/L);if(!first)first=d;let best=Math.min(W[w].r,blk),hv=null;
  for(const q of tg){const c=[q.x-o[0],q.y+1.3-o[1],q.z-o[2]],tt=c[0]*d[0]+c[1]*d[1]+c[2]*d[2];if(tt<0||tt>best)continue;const e=[c[0]-d[0]*tt,c[1]-d[1]*tt,c[2]-d[2]*tt];if(Math.hypot(...e)<.85){best=tt;hv=q}}
  if(hv){hitId=hv.id;hurt(r,hv,p,W[w].d,w)}}
 cast(r,{t:'sh',id:p.id,w,o,d:first||[0,0,-1],h:hitId},p)}
/* ---------- CS: rodadas ---------- */
function endRound(r,win){const c=r.cs;if(c.ph==='end')return;c.ph='end';c.t=T.end;if(win===0)c.a++;else if(win===1)c.b++;
 for(const p of members(r)){p.m+=(win<0?900:p.team===win?1500:900);if(p.conn)send(p.conn,{t:'ms',m:p.m,own:[...p.own],ap:p.ap,hm:p.hm,med:p.med})}cast(r,{t:'rd',ph:'end',r:c.r,a:c.a,b:c.b,tm:T.end,win})}
function nextRound(r){const c=r.cs;if(c.a>=4||c.b>=4||c.r>=7){over(r,c.a>c.b?0:c.b>c.a?1:-1,true);return}c.r++;c.ph='buy';c.t=T.buy;spawnCS(r);cast(r,{t:'rd',ph:'buy',r:c.r,a:c.a,b:c.b,tm:T.buy})}
/* ---------- fim de partida e progresso ---------- */
function over(r,win,team){if(r.st!=='play')return;r.st='over';r.ov=now()+T.reset*1000;const m=members(r),res=[];
 for(const p of m){const w=r.mode==='br'?(win&&win.id===p.id):team?(win===p.team):false;if(r.mode==='br'&&w)p.pl=1;const xp=r.mode==='tr'?0:p.k*10+(w?50:10)+(r.mode==='br'?Math.max(0,r.n0-p.pl)*2:0),co=r.mode==='tr'?0:p.k*15+(w?100:20);
  res.push({id:p.id,nick:p.nick,k:p.k,d:p.d,pl:p.pl,team:p.team,w,xp,co});
  if(r.mode!=='tr'&&!p.left){const u=p.u;u.xp+=xp;u.coins+=co;u.k+=p.k;u.g++;if(w)u.w++;u.h.unshift((w?'🏆 ':'💀 ')+p.k+' abates ('+r.mode.toUpperCase()+')');u.h=u.h.slice(0,8);touch(u);if(p.conn)send(p.conn,{t:'prog',xp,co,k:p.k,w:w?1:0,h:u.h[0],prof:pubU(u)})}}
 res.sort((a,b)=>(b.w-a.w)||(b.k-a.k));cast(r,{t:'over',mode:r.mode,win:r.mode==='br'?(win?win.id:0):win,res,cs:r.cs&&{a:r.cs.a,b:r.cs.b}});bc(r)}
/* ---------- relógio do servidor ---------- */
let tk=0;function tick(){const t=now(),dt=.05;tk++;
 for(const r of rooms.values()){
  for(const p of members(r)){if(p.off&&t-p.off>(r.st==='play'?T.grace:20)*1000){if(p.conn)p.conn.room=null;r.pl.delete(p.id);if(r.host===p.id)r.host=[...r.pl.keys()][0];if(!r.pl.size){rooms.delete(r.code);break}
    if(r.st==='play'){if(p.alive){p.alive=false;die(r,p,null,-1,true)}chk(r)}bc(r)}}
  if(!rooms.has(r.code))continue;
  if(r.st==='lobby'&&r.cd>0){r.cd-=dt;if(!okStart(r))r.cd=0;else if(r.cd<=0)begin(r);else if(tk%20==0)bc(r)}
  else if(r.st==='over'&&t>r.ov){r.st='lobby';for(const p of members(r)){p.ready=false;p.alive=false;if(p.off)r.pl.delete(p.id)}if(!r.pl.size){rooms.delete(r.code);continue}if(!r.pl.has(r.host))r.host=[...r.pl.keys()][0];bc(r);autoCd(r)}
  else if(r.st==='play'){r.el+=dt;
   if(r.mode==='br'){r.zr=Math.max(8,100-r.el*.5);if(r.el>25)for(const p of alive(r))if(Math.hypot(p.x,p.z)>r.zr){p.hp-=3*dt;if(p.hp<=0)die(r,p,null,-2)}}
   else if(r.mode==='cs'){const c=r.cs;c.t-=dt;if(c.t<=0){if(c.ph==='buy'){c.ph='live';c.t=T.live;cast(r,{t:'rd',ph:'live',r:c.r,a:c.a,b:c.b,tm:T.live})}else if(c.ph==='live'){const m=members(r),A=m.filter(p=>p.team===0&&p.alive).length,B=m.filter(p=>p.team===1&&p.alive).length;endRound(r,A>B?0:B>A?1:-1)}else nextRound(r)}}
   else if(r.mode==='tr'){for(const p of members(r))if(!p.alive&&p.rt&&t>p.rt&&!p.off){p.rt=0;p.alive=true;p.hp=100;p.lt=0;p.x=rnd(40)-20;p.z=rnd(40)-20;send(p.conn,{t:'spawn',x:p.x,y:0,z:p.z,hp:100,own:[...p.own],ap:0,hm:0,med:0,m:0});cast(r,{t:'respawn',id:p.id})}}
   if(tk%2==0){const ps=members(r),sc=tk%20==0;const snap={t:'snap',p:ps.map(p=>[p.id,+p.x.toFixed(2),+p.y.toFixed(2),+p.z.toFixed(2),+p.yaw.toFixed(2),+p.pit.toFixed(2),p.fl|(p.off?32:0),Math.max(0,Math.round(p.hp)),p.w,p.alive?1:0,p.mg|0]),n:alive(r).length};if(r.mode==='br')snap.z=+r.zr.toFixed(1);if(sc)snap.sc=ps.map(p=>[p.id,p.k,p.d]);cast(r,snap)}}}}
/* ---------- mensagens ---------- */
const H={
 hello(c,m){let u=m.tok&&TOK[m.tok];if(!u)u=newUser(m.nick,m.prog);else{const n=sane(m.nick,14);if(n&&n!==u.nick){u.nick=n;touch(u)}}
  const old=on.get(u.id);if(old&&old!==c){old.u=null;old.room=c.room||old.room;old.sock.end()}c.u=u;on.set(u.id,c);c.cos=m.cos;send(c,{t:'welcome',id:u.id,tok:u.tok,prof:pubU(u),n:on.size,t0:now()});
  for(const r of rooms.values()){const p=r.pl.get(u.id);if(p){p.conn=c;p.off=0;c.room=r;bc(r);if(r.st==='play')send(c,startMsg(r,p));break}}pushF(u);notifyF(u)},
 ping(c,m){send(c,{t:'pong',ts:m.ts})},
 create(c,m){const mode=MAXP[m.mode]?m.mode:'br';joinRoom(c,mkRoom(mode,!!m.pub),m.cos)},
 join(c,m){const r=rooms.get(String(m.code||'').toUpperCase().trim());if(!r)return send(c,{t:'err',m:'Sala não encontrada'});joinRoom(c,r,m.cos)},
 quick(c,m){const mode=MAXP[m.mode]?m.mode:'br';let r=[...rooms.values()].find(x=>x.pub&&x.mode===mode&&x.st==='lobby'&&x.pl.size<MAXP[mode]);if(!r)r=mkRoom(mode,true);joinRoom(c,r,m.cos)},
 leave(c){leaveRoom(c)},
 ready(c,m){const p=c.room&&c.room.pl.get(c.u.id);if(p&&c.room.st==='lobby'){p.ready=!!m.v;bc(c.room)}},
 team(c,m){const r=c.room,p=r&&r.pl.get(c.u.id);if(!p||r.st!=='lobby'||r.mode!=='cs')return;const t=m.v?1:0;if(members(r).filter(q=>q.team===t&&q!==p).length>=4)return send(c,{t:'err',m:'Equipe cheia'});p.team=t;bc(r);autoCd(r)},
 start(c){const r=c.room;if(!r||r.host!==c.u.id||r.st!=='lobby')return;if(!okStart(r))return send(c,{t:'err',m:'Jogadores insuficientes'+(r.mode==='cs'?' (precisa de alguém em cada equipe)':'')});begin(r)},
 end(c){const r=c.room;if(r&&r.host===c.u.id&&r.st==='play'&&r.mode==='tr')over(r,null)},
 st(c,m){const r=c.room,p=r&&r.pl.get(c.u.id);if(!p||!p.alive||r.st!=='play')return;const t=now(),dt=Math.min(1,Math.max(.02,(t-p.lt)/1000)),x=+m.x,y=+m.y,z=+m.z;if([x,y,z,m.yaw,m.pit].some(v=>!isFinite(+v)))return;
  const lim=r.mode==='cs'?40:125;if(Math.abs(x)>lim||Math.abs(z)>lim||y<-1||y>80)return send(c,{t:'corr',x:p.x,y:p.y,z:p.z});
  if(p.lt&&Math.hypot(x-p.x,z-p.z)>((m.fl&4?9:6)*dt+1.5))return send(c,{t:'corr',x:p.x,y:p.y,z:p.z});
  p.lt=t;p.x=x;p.y=y;p.z=z;p.yaw=+m.yaw;p.pit=Math.max(-3,Math.min(3,+m.pit||0));p.fl=m.fl&31;p.w=clamp(m.w,5);p.mg=clamp(m.mg,99)},
 sh(c,m){const r=c.room,p=r&&r.pl.get(c.u.id);if(p)shot(r,p,m)},
 buy(c,m){const r=c.room,p=r&&r.pl.get(c.u.id);if(!p||r.mode!=='cs'||r.cs.ph!=='buy'||!p.alive)return;const k=String(m.k),pr=PRICE[k];if(!pr||p.m<pr)return send(c,{t:'err',m:'Dinheiro insuficiente'});
  if(k==='ar'){if(p.ap>0)return;p.ap=100}else if(k==='hm'){if(p.hm)return;p.hm=1}else if(k==='med')p.med++;else p.own.add(+k);p.m-=pr;send(c,{t:'ms',m:p.m,own:[...p.own],ap:p.ap,hm:p.hm,med:p.med,k})},
 heal(c){const r=c.room,p=r&&r.pl.get(c.u.id);if(!p||!p.alive||p.hp>=100||now()-p.lh<3000)return;if(r.mode==='cs'){if(p.med<1)return;p.med--}p.lh=now();p.hp=Math.min(100,p.hp+40);send(c,{t:'ms',m:p.m,own:[...p.own],ap:p.ap,hm:p.hm,med:p.med})},
 fadd(c,m){const t=DB.users[String(m.id)],u=c.u;if(!t||t===u)return send(c,{t:'err',m:'ID não encontrado'});if(u.fr.includes(t.id))return send(c,{t:'err',m:'Já são amigos'});if(u.rq.includes(t.id)){return H.facc(c,{id:t.id})}
  if(!t.rq.includes(u.id)){t.rq.push(u.id);touch(t)}pushF(t);send(c,{t:'info',m:'Pedido enviado para '+t.nick})},
 facc(c,m){const u=c.u,id=String(m.id),t=DB.users[id];if(!t||!u.rq.includes(id))return;u.rq=u.rq.filter(x=>x!==id);if(!u.fr.includes(id))u.fr.push(id);if(!t.fr.includes(u.id))t.fr.push(u.id);t.rq=t.rq.filter(x=>x!==u.id);touch(u);touch(t);pushF(u);pushF(t)},
 fdec(c,m){const u=c.u;u.rq=u.rq.filter(x=>x!==String(m.id));touch(u);pushF(u)},
 frem(c,m){const u=c.u,id=String(m.id),t=DB.users[id];u.fr=u.fr.filter(x=>x!==id);touch(u);if(t){t.fr=t.fr.filter(x=>x!==u.id);touch(t);pushF(t)}pushF(u)},
 inv(c,m){const r=c.room,t=on.get(String(m.id));if(!r||r.st!=='lobby'||!t||!c.u.fr.includes(t.u.id))return send(c,{t:'err',m:'Amigo offline ou sala indisponível'});send(t,{t:'invite',from:{id:c.u.id,nick:c.u.nick},code:r.code,mode:r.mode});send(c,{t:'info',m:'Convite enviado'})},
 invd(c,m){const t=on.get(String(m.id));if(t)send(t,{t:'info',m:c.u.nick+' recusou o convite'})}};
function handle(c,raw){let m;try{m=JSON.parse(raw)}catch(e){return}if(!m||typeof m.t!=='string'||!Object.hasOwn(H,m.t))return;
 const n=now();c.tk=Math.min(120,(c.tk??120)+(n-(c.tl||n))*.1);c.tl=n;if(--c.tk<0)return;if(m.t!=='hello'&&m.t!=='ping'&&!c.u)return send(c,{t:'err',m:'não autenticado'});try{H[m.t](c,m)}catch(e){console.error(m.t,e)}}
function drop(c){if(c.dead)return;c.dead=true;const u=c.u;if(!u||on.get(u.id)!==c)return;on.delete(u.id);const r=c.room;if(r){const p=r.pl.get(u.id);if(p){p.conn=null;p.off=now();bc(r)}}notifyF(u)}
/* ---------- HTTP + upgrade ---------- */
const MIME={'.html':'text/html; charset=utf-8','.js':'application/javascript','.css':'text/css','.png':'image/png','.ico':'image/x-icon','.json':'application/json'};
const srv=http.createServer((req,res)=>{const u=decodeURIComponent((req.url||'/').split('?')[0]);if(u==='/health'){res.writeHead(200,{'Content-Type':'application/json'});return res.end(JSON.stringify({ok:1,online:on.size,rooms:rooms.size}))}
 const f=path.normalize(path.join(PUB,u==='/'?'index.html':u));if(!f.startsWith(PUB)){res.writeHead(403);return res.end()}
 fs.readFile(f,(e,d)=>{if(e){res.writeHead(404);return res.end('404')}res.writeHead(200,{'Content-Type':MIME[path.extname(f)]||'application/octet-stream','Cache-Control':'no-cache'});res.end(d)})});
srv.on('upgrade',(req,sock)=>{const key=req.headers['sec-websocket-key'];if(!key||!(req.url||'').startsWith('/ws')){sock.destroy();return}
 if(E.ALLOWED_ORIGINS&&req.headers.origin&&!E.ALLOWED_ORIGINS.split(',').includes(req.headers.origin)){sock.destroy();return}
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');
 const c={sock,buf:Buffer.alloc(0),fr:[],alive:true,u:null,room:null,dead:false};sock.setNoDelay(true);sock.on('data',d=>parse(c,d));sock.on('close',()=>drop(c));sock.on('error',()=>{})});
setInterval(()=>{for(const c of on.values()){if(!c.alive){c.sock.destroy();continue}c.alive=false;frame(c,9,Buffer.alloc(0))}},10000).unref();
setInterval(tick,50).unref();setInterval(flush,3000).unref();
process.on('SIGTERM',()=>flush().then(()=>process.exit(0)));process.on('SIGINT',()=>flush().then(()=>process.exit(0)));
(async()=>{load();if(SBU&&SBK)try{await sbLoad();console.log('Supabase: contas carregadas')}catch(e){console.error('Supabase indisponível, usando arquivo:',e.message)}
 srv.listen(PORT,'0.0.0.0',()=>console.log('BATTLE ARENA online na porta '+PORT))})();
module.exports={srv,rooms,on,DB,flush};
