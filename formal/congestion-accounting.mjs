// Bounded host abstraction: two logical frames, four packet identities, unit sizes.
// The window policy is illustrative, not RFC 9002 congestion control.
// An ACK of a previously lost packet establishes delivery but never refunds credit twice.
// No actual QUIC packet parsing, timers, network, or guest execution claim.
function ok(b,m){if(!b)throw Error(m)}
function initial(){return {window:2,inflight:0,delivered:[false,false],packets:[]}}
function transition(s,e,mutant=false){
  const n=JSON.parse(JSON.stringify(s));
  if(e.kind==="send"){
    if(n.packets.length>=4||n.delivered[e.frame]||n.inflight>=n.window||n.packets.some(p=>p.frame===e.frame&&p.status==="flight"))return null;
    n.packets.push({frame:e.frame,status:"flight"});n.inflight++;return n;
  }
  const p=n.packets[e.id];if(!p)return null;
  if(e.kind==="loss"){
    if(p.status!=="flight")return null;
    p.status="lost";n.inflight--;n.window=Math.max(1,Math.floor(n.window/2));return n;
  }
  if(e.kind!=="ack")throw Error("unknown event");
  if(p.status==="acked"){if(mutant)n.inflight--;return n}
  if(p.status==="flight"){n.inflight--;n.window=Math.min(3,n.window+1)}
  p.status="acked";n.delivered[p.frame]=true;return n;
}
function explore(mutant=false){
  const events=[{kind:"send",frame:0},{kind:"send",frame:1}];
  for(let id=0;id<4;id++)for(const kind of ["ack","loss"])events.push({kind,id});
  const queue=[initial()],seen=new Set([JSON.stringify(queue[0])]);
  let accepted=0,rejected=0,late=0,duplicates=0,retransmissions=0;
  for(let i=0;i<queue.length;i++){
    const s=queue[i];
    ok(s.inflight===s.packets.filter(p=>p.status==="flight").length&&s.inflight>=0,"inflight accounting");
    ok(s.window>=1&&s.window<=3,"window bounds");
    for(let frame=0;frame<2;frame++){
      ok(s.packets.filter(p=>p.frame===frame&&p.status==="flight").length<=1,"one live attempt");
      ok(s.delivered[frame]===s.packets.some(p=>p.frame===frame&&p.status==="acked"),"delivery invariant");
    }
    for(const e of events){
      const n=transition(s,e,mutant);if(!n){rejected++;continue}
      accepted++;
      ok(s.delivered.every((v,j)=>!v||n.delivered[j]),"delivery rollback");
      if(e.kind==="send"){ok(s.inflight<s.window&&!s.delivered[e.frame]&&n.inflight===s.inflight+1,"send admission");if(s.packets.some(p=>p.frame===e.frame))retransmissions++}
      if(e.kind==="ack"&&s.packets[e.id].status==="lost"){ok(n.inflight===s.inflight&&n.window===s.window,"late ACK accounting");late++}
      if(e.kind==="ack"&&s.packets[e.id].status==="acked"){ok(JSON.stringify(n)===JSON.stringify(s),"duplicate ACK mutation");duplicates++}
      const key=JSON.stringify(n);if(!seen.has(key)){seen.add(key);queue.push(n)}
    }
  }
  ok(late&&duplicates&&retransmissions,"vacuous coverage");
  return {states:seen.size,accepted,rejected,late,duplicates,retransmissions};
}
function verify(){const r=explore();let detected=false;try{explore(true)}catch(e){detected=e.message==="duplicate ACK mutation"}ok(detected,"negative control");return {...r,mutantDetected:detected}}
console.log("PASS congestion accounting",JSON.stringify(verify()));
