require('dotenv').config();
const express=require('express'),helmet=require('helmet'),rate=require('express-rate-limit'),cookie=require('cookie-parser'),
jwt=require('jsonwebtoken'),bcrypt=require('bcryptjs'),Database=require('better-sqlite3');
const {JWT_SECRET,ADMIN_USER,ADMIN_PASS,CRICAPI_KEY,FOOTBALL_KEY,TENNIS_KEY,PORT=3000}=process.env;
if(!JWT_SECRET||JWT_SECRET.length<32||!ADMIN_USER||!ADMIN_PASS||ADMIN_PASS.length<12){
  console.error('Set JWT_SECRET (32+ chars), ADMIN_USER and ADMIN_PASS (12+ chars) in .env');process.exit(1)}

/* ---------- database ---------- */
const db=new Database(process.env.DB_PATH||'king.db');
db.pragma('journal_mode=WAL');
db.exec(`create table if not exists admins(user text primary key,hash text);
create table if not exists matches(id text primary key,sport text,status text,comp text,home text,away text,hs text,as_ text,note text,start text,hidden int default 0,updated int);
create table if not exists news(id integer primary key autoincrement,title_en text,title_ur text,url text,created int);
create table if not exists settings(k text primary key,v text);`);
db.prepare('insert into admins values(?,?) on conflict(user) do update set hash=excluded.hash').run(ADMIN_USER,bcrypt.hashSync(ADMIN_PASS,12));
const DEF={poll_cricket:'1200',poll_football:'60',poll_tennis:'1500',banner_en:'',banner_ur:''};
const getS=k=>(db.prepare('select v from settings where k=?').get(k)||{v:DEF[k]}).v;
const setS=(k,v)=>db.prepare('insert into settings values(?,?) on conflict(k) do update set v=excluded.v').run(k,String(v));

/* ---------- providers (each returns normalized matches) ---------- */
const J=async(u,h)=>{const r=await fetch(u,{headers:h,signal:AbortSignal.timeout(15000)});if(!r.ok){const e=new Error('HTTP '+r.status+(r.status==429?' (daily/minute quota reached)':r.status==401||r.status==403?' (check API key/plan)':''));e.code=r.status;throw e}return r.json()};
const providers={
 async cricket(){ // CricAPI
  if(!CRICAPI_KEY)return null;
  const j=await J(`https://api.cricapi.com/v1/currentMatches?apikey=${CRICAPI_KEY}&offset=0`);
  if(j.status!=='success')throw new Error('CricAPI: '+(j.reason||j.status));
  return (j.data||[]).map(m=>{const [h,a]=m.teams||[];
   const sc=t=>(m.score||[]).filter(s=>t&&(s.inning||'').toLowerCase().includes(t.toLowerCase())).map(s=>`${s.r}/${s.w} (${s.o})`).join(' & ');
   return {id:'c'+m.id,sport:'cricket',status:m.matchEnded?'result':m.matchStarted?'live':'upcoming',comp:m.name,home:h||'',away:a||'',hs:sc(h),as_:sc(a),note:m.status||'',start:m.dateTimeGMT||''}})},
 async football(){ // football-data.org v4 (free tier: 10 req/min, 12 major competitions, delayed scores)
  if(!FOOTBALL_KEY)return null;
  const d=n=>new Date(Date.now()+n*864e5).toISOString().slice(0,10);
  const j=await J(`https://api.football-data.org/v4/matches?dateFrom=${d(-1)}&dateTo=${d(2)}`,{'X-Auth-Token':FOOTBALL_KEY});
  if(!Array.isArray(j.matches))throw new Error('football-data: '+(j.message||'bad response'));
  return j.matches.map(m=>({id:'f'+m.id,sport:'football',
   status:['IN_PLAY','PAUSED','LIVE'].includes(m.status)?'live':['FINISHED','AWARDED','CANCELLED','POSTPONED','SUSPENDED'].includes(m.status)?'result':'upcoming',
   comp:m.competition?.name||'',home:m.homeTeam?.name||'',away:m.awayTeam?.name||'',
   hs:m.score?.fullTime?.home??'',as_:m.score?.fullTime?.away??'',note:m.status==='PAUSED'?'Half time':m.status==='FINISHED'?'Full time':m.status==='IN_PLAY'?'In play':m.status.replace(/_/g,' '),start:m.utcDate||''}))},
 async tennis(){ // Live Tennis API (free key: live + upcoming only)
  if(!TENNIS_KEY)return null;
  const H={'X-API-Key':TENNIS_KEY},B='https://api.livetennisapi.com/api/public/v1';
  const list=async st=>{const j=await J(`${B}/matches?status=${st}&limit=100`,H);return Array.isArray(j)?j:(j.data||[])};
  const norm=(m,st)=>{const g=m.score?.games||[[],[]],n=Math.max(g[0]?.length||0,g[1]?.length||0),sets=[];
   for(let i=0;i<n;i++)sets.push(`${g[0]?.[i]??0}-${g[1]?.[i]??0}`);
   return {id:'t'+m.id,sport:'tennis',status:st,comp:[m.tournament,m.round].filter(Boolean).join(' · '),home:m.p1?.name||'',away:m.p2?.name||'',
    hs:n?String(g[0]?.[n-1]??''):'',as_:n?String(g[1]?.[n-1]??''):'',note:sets.join(', ')+(m.score?.points?` (${m.score.points.join?m.score.points.join('-'):m.score.points})`:''),start:m.start_time||m.scheduled_at||m.start||''}};
  const lv=(await list('live')).map(m=>norm(m,'live')),up=(await list('upcoming')).map(m=>norm(m,'upcoming'));
  // free plan has no "completed" list: confirm matches that just left the live board with one lookup each
  const seen=new Set(lv.map(m=>m.id)),gone=db.prepare("select id from matches where sport='tennis' and status='live'").all().filter(r=>!seen.has(r.id)).slice(0,5),fin=[];
  for(const r of gone){try{const m=await J(`${B}/matches/${r.id.slice(1)}`,H),x=m.data||m;fin.push(norm(x,/live|progress/i.test(x.status||'')?'live':/sched|upcoming/i.test(x.status||'')?'upcoming':'result'))}catch{}}
  return [...lv,...fin,...up]}
};

/* ---------- polling + live push ---------- */
const clients=new Set(),state={},back={};let lastHash='';
const up=db.prepare(`insert into matches(id,sport,status,comp,home,away,hs,as_,note,start,updated) values(@id,@sport,@status,@comp,@home,@away,@hs,@as_,@note,@start,@u)
 on conflict(id) do update set status=@status,comp=@comp,home=@home,away=@away,hs=@hs,as_=@as_,note=@note,start=@start,updated=@u`);
async function poll(sport){
 try{const rows=await providers[sport]();
  if(rows===null){state[sport]={ok:false,msg:'not configured'};return}
  const u=Date.now();db.transaction(()=>rows.forEach(r=>up.run({...r,u})))();
  state[sport]={ok:true,at:u,count:rows.length};
  db.prepare('delete from matches where updated<?').run(u-5*864e5);
  const h=db.prepare('select group_concat(id||status||hs||as_||note) h from matches').get().h||'';
  if(h!==lastHash){lastHash=h;broadcast()}
 }catch(e){state[sport]={ok:false,msg:e.message,at:Date.now()};console.error(sport,e.message);if(e.code==429)back[sport]=Date.now()+3600e3}
}
const broadcast=()=>clients.forEach(r=>r.write(`event: update\ndata: ${Date.now()}\n\n`));
function loop(sport){poll(sport).finally(()=>setTimeout(()=>loop(sport),Math.max(15000,(+getS('poll_'+sport)||60)*1000,(back[sport]||0)-Date.now())))}
['cricket','football','tennis'].forEach(loop);
setInterval(()=>clients.forEach(r=>r.write(': ping\n\n')),25000);

/* ---------- web ---------- */
const app=express();app.set('trust proxy',1);
app.use(helmet({contentSecurityPolicy:{directives:{defaultSrc:["'self'"],scriptSrc:["'self'","'unsafe-inline'"],styleSrc:["'self'","'unsafe-inline'"],imgSrc:["'self'","data:"],connectSrc:["'self'"]}}}));
app.use(express.json({limit:'50kb'}));app.use(cookie());
const page=f=>(req,res)=>res.sendFile(__dirname+'/'+f);
app.get('/',page('index.html'));app.get('/index.html',page('index.html'));app.get('/admin.html',page('admin.html'));
const live=(rows)=>rows.filter(r=>!(r.status==='live'&&Date.now()-r.updated>6*3600e3));
app.get('/api/matches',(req,res)=>{
 const {sport,team}=req.query;let q='select id,sport,status,comp,home,away,hs,as_ as aw,note,start from matches where hidden=0',p=[];
 if(sport){q+=' and sport=?';p.push(sport)}
 if(team){q+=' and (home like ? or away like ?)';p.push(`%${team}%`,`%${team}%`)}
 res.json({matches:live(db.prepare(q+' order by start desc').all(...p).map(r=>({...r,updated:Date.now()}))),providers:state})});
app.get('/api/teams',(req,res)=>res.json(db.prepare(`select distinct n from(select home n from matches where sport='cricket' union select away from matches where sport='cricket') where n!='' order by n`).all().map(r=>r.n)));
app.get('/api/stream',(req,res)=>{res.set({'Content-Type':'text/event-stream','Cache-Control':'no-cache',Connection:'keep-alive'});res.flushHeaders();res.write('retry: 5000\n\n');clients.add(res);req.on('close',()=>clients.delete(res))});
const bbb={};
app.get('/api/commentary/:id',async(req,res)=>{
 if(!CRICAPI_KEY||!/^c[\w-]+$/.test(req.params.id))return res.status(400).json({error:'unavailable'});
 const id=req.params.id.slice(1),c=bbb[id];if(c&&Date.now()-c.t<20000)return res.json(c.d);
 try{const j=await J(`https://api.cricapi.com/v1/match_bbb?apikey=${CRICAPI_KEY}&id=${id}`);
  if(j.status!=='success')throw new Error(j.reason||'no commentary for this match');
  const d={bbb:j.data?.bbb||j.data||[]};bbb[id]={t:Date.now(),d};res.json(d)}catch(e){res.status(502).json({error:e.message})}});
app.get('/api/news',(req,res)=>res.json(db.prepare('select id,title_en,title_ur,url from news order by id desc limit 30').all()));
app.get('/api/config',(req,res)=>res.json({banner_en:getS('banner_en'),banner_ur:getS('banner_ur')}));

/* ---------- admin ---------- */
const auth=(req,res,next)=>{try{req.u=jwt.verify(req.cookies.k,JWT_SECRET).u;next()}catch{res.status(401).json({error:'login required'})}};
const sameOrigin=(req,res,next)=>{const o=req.get('origin');if(o&&new URL(o).host!==req.get('host'))return res.status(403).end();next()};
app.use('/api/admin',sameOrigin);
app.post('/api/admin/login',rate({windowMs:15*60e3,max:10,standardHeaders:true}),(req,res)=>{
 const {user,pass}=req.body||{},r=db.prepare('select hash from admins where user=?').get(String(user));
 if(!r||!bcrypt.compareSync(String(pass),r.hash))return res.status(401).json({error:'Invalid credentials'});
 res.cookie('k',jwt.sign({u:user},JWT_SECRET,{expiresIn:'8h'}),{httpOnly:true,sameSite:'strict',secure:req.secure,maxAge:8*3600e3});res.json({ok:1})});
app.post('/api/admin/logout',(req,res)=>{res.clearCookie('k');res.json({ok:1})});
app.get('/api/admin/me',auth,(req,res)=>res.json({user:req.u}));
app.get('/api/admin/state',auth,(req,res)=>res.json({keys:{cricket:!!CRICAPI_KEY,football:!!FOOTBALL_KEY,tennis:!!TENNIS_KEY},settings:Object.fromEntries(Object.keys(DEF).map(k=>[k,getS(k)])),providers:state,
 matches:db.prepare('select id,sport,status,home,away,hidden from matches order by updated desc limit 200').all(),news:db.prepare('select * from news order by id desc').all()}));
app.put('/api/admin/settings',auth,(req,res)=>{for(const k of Object.keys(DEF))if(k in req.body){let v=String(req.body[k]).slice(0,300);if(k.startsWith('poll_'))v=String(Math.min(3600,Math.max(15,+v||60)));setS(k,v)}broadcast();res.json({ok:1})});
app.post('/api/admin/news',auth,(req,res)=>{const {title_en,title_ur,url}=req.body||{};if(!title_en)return res.status(400).json({error:'title required'});
 if(url&&!/^https?:\/\//.test(url))return res.status(400).json({error:'bad url'});
 db.prepare('insert into news(title_en,title_ur,url,created) values(?,?,?,?)').run(String(title_en).slice(0,200),String(title_ur||'').slice(0,200),url||'',Date.now());res.json({ok:1})});
app.delete('/api/admin/news/:id',auth,(req,res)=>{db.prepare('delete from news where id=?').run(+req.params.id);res.json({ok:1})});
app.post('/api/admin/hide',auth,(req,res)=>{db.prepare('update matches set hidden=? where id=?').run(req.body.hidden?1:0,String(req.body.id));broadcast();res.json({ok:1})});
app.post('/api/admin/refresh',auth,async(req,res)=>{const w=['cricket','football','tennis'].filter(k=>!back[k]);await Promise.all(w.map(poll));res.json({providers:state})});
app.listen(PORT,()=>console.log('KING SPORTS PANEL on :'+PORT));
