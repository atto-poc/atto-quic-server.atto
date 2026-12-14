// Bounded offset/credit projection, two streams, two byte positions each.
// Tracks highest offset (not packet count), contiguous consumption, fixed final size,
// and reset final-size charging. Conservative reset handling; no real QUIC wire,
// retransmission timer, congestion control, path validation or native Atto claim.
function ok(b,m){if(!b)throw Error(m)}
function initial(){return {streams:[0,1].map(()=>({high:0,mask:0,cursor:0,final:-1,reset:false})),charged:0}}
function transition(s,e){
  const n=JSON.parse(JSON.stringify(s)),x=n.streams[e.id];
  if(x.reset)return null;
  if(e.kind==="consume"){
    if(x.cursor>=2||!(x.mask&(1<<x.cursor)))return null;
    x.cursor++;return n;
  }
  const end=e.kind==="data"?e.offset+1:e.offset;
  if(end<0||end>2)return null;
  if(x.final!==-1&&(end>x.final||(e.kind!=="data"&&end!==x.final)))return null;
  if(e.kind!=="data"&&end<x.high)return null;
  const high=Math.max(x.high,end),delta=high-x.high;
  const streamLimit=Math.min(2,1+x.cursor),connLimit=2+n.streams.reduce((a,y)=>a+y.cursor,0);
  if(high>streamLimit||n.charged+delta>connLimit)return null;
  x.high=high;n.charged+=delta;
  if(e.kind==="data")x.mask|=1<<e.offset;
  else {x.final=end;if(e.kind==="reset")x.reset=true;}
  return n;
}
function verify(){
  const events=[];
  for(let id=0;id<2;id++){
    events.push({id,kind:"consume"});
    for(let offset=0;offset<2;offset++)events.push({id,kind:"data",offset});
    for(let offset=0;offset<=2;offset++)for(const kind of ["fin","reset"])events.push({id,kind,offset});
  }
  const queue=[initial()],seen=new Set([JSON.stringify(queue[0])]);let accepted=0,rejected=0,duplicate=0,finalConflicts=0;
  for(let i=0;i<queue.length;i++){
    const s=queue[i];
    ok(s.charged===s.streams.reduce((a,x)=>a+x.high,0),"offset accounting");
    ok(s.charged<=2+s.streams.reduce((a,x)=>a+x.cursor,0),"connection credit");
    for(const x of s.streams){
      ok(x.cursor<=x.high&&x.high<=Math.min(2,1+x.cursor),"stream credit");
      ok(x.final===-1||x.high===x.final,"final-size invariant");
      for(let j=0;j<x.cursor;j++)ok(x.mask&(1<<j),"consumed gap");
      for(let j=x.high;j<2;j++)ok(!(x.mask&(1<<j)),"received beyond high offset");
    }
    for(const e of events){
      const x=s.streams[e.id],n=transition(s,e);
      if(!n){rejected++;if(!x.reset&&e.kind!=="data"&&e.kind!=="consume"&&x.final!==-1&&e.offset!==x.final)finalConflicts++;continue;}
      accepted++;
      const y=n.streams[e.id];
      ok(n.charged>=s.charged,"credit rollback");
      ok(JSON.stringify(n.streams[1-e.id])===JSON.stringify(s.streams[1-e.id]),"stream interference");
      if(x.final!==-1)ok(y.final===x.final,"final size changed");
      if(e.kind==="data"&&(x.mask&(1<<e.offset))){ok(JSON.stringify(n)===JSON.stringify(s),"duplicate charged");duplicate++}
      const key=JSON.stringify(n);if(!seen.has(key)){seen.add(key);queue.push(n)}
    }
  }
  ok(duplicate>0&&finalConflicts>0,"nonvacuous checks");
  // Explicit reorder: FIN arrives after credit was raised, before last data.
  let s=initial();for(const e of [{id:0,kind:"data",offset:0},{id:0,kind:"consume"},{id:0,kind:"fin",offset:2},{id:0,kind:"data",offset:1},{id:0,kind:"consume"}]){s=transition(s,e);ok(s,"reordered trace")}
  ok(s.streams[0].cursor===2&&s.streams[0].final===2,"complete stream");
  return {states:seen.size,accepted,rejected,duplicate,finalConflicts};
}
console.log("PASS QUIC offset credit",JSON.stringify(verify()));
