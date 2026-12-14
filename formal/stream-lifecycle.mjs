// Abstract host model, NOT a QUIC wire implementation or congestion controller.
// Fixed lifetime credit (no MAX_DATA updates), three stream identities, two active,
// two migration epochs. A response event abstracts authenticated path validation.
function assert(ok,msg){if(!ok)throw Error(msg)}
function initial(){return {path:"a",pending:null,epoch:0,closed:false,next:0,credit:4,streams:[]}}
function transition(s,event){
  const n=JSON.parse(JSON.stringify(s));
  if(n.closed)return null;
  const st=n.streams.find(x=>x.id===event.id);
  switch(event.kind){
    case "open":if(n.streams.filter(x=>x.status==="open").length>=2||n.next>=3)return null;n.streams.push({id:n.next++,status:"open",credit:2,buffer:0});break;
    case "data":if(!st||st.status!=="open"||st.credit===0||n.credit===0)return null;st.credit--;n.credit--;st.buffer++;break;
    case "consume":if(!st||st.status!=="open"||st.buffer===0)return null;st.buffer--;break;
    case "cancel":case "finish":if(!st||st.status!=="open"||(event.kind==="finish"&&st.buffer!==0))return null;st.status=event.kind==="cancel"?"cancelled":"finished";st.buffer=0;break;
    case "challenge":if(n.epoch>=2||event.path===n.path)return null;n.pending={path:event.path,epoch:++n.epoch};break;
    case "response":if(!n.pending||n.pending.path!==event.path||n.pending.epoch!==event.epoch)return null;n.path=event.path;n.pending=null;break;
    case "close":n.closed=true;n.pending=null;for(const x of n.streams)if(x.status==="open"){x.status="cancelled";x.buffer=0}break;
    default:throw Error("unknown event");
  }
  return n;
}
function verify(){
  const events=[{kind:"open"},{kind:"close"}];
  for(let id=0;id<3;id++)for(const kind of ["data","consume","cancel","finish"])events.push({kind,id});
  for(const path of ["a","b","c"]){events.push({kind:"challenge",path});for(let epoch=1;epoch<=2;epoch++)events.push({kind:"response",path,epoch})}
  const seen=new Set(),queue=[initial()];let transitions=0;
  for(let i=0;i<queue.length;i++){
    const s=queue[i],key=JSON.stringify(s);if(seen.has(key))continue;seen.add(key);
    assert(s.streams.filter(x=>x.status==="open").length<=2,"stream cap");
    assert(s.next===s.streams.length&&s.streams.every((x,j)=>x.id===j),"identity reuse");
    assert(s.credit>=0&&s.credit===4-s.streams.reduce((a,x)=>a+2-x.credit,0),"connection credit");
    for(const x of s.streams)assert(x.credit>=0&&x.buffer>=0&&x.buffer<=2-x.credit&&(x.status==="open"||x.buffer===0),"stream buffer");
    if(s.closed)assert(!s.pending&&s.streams.every(x=>x.status!=="open"),"close reclaim");
    for(const e of events){
      const n=transition(s,e);if(!n)continue;transitions++;
      assert(!s.closed,"closed admission");
      if(e.kind!=="response")assert(n.path===s.path,"unvalidated path");
      if(e.kind==="response")assert(s.pending.path===e.path&&s.pending.epoch===e.epoch,"stale validation");
      if(["cancel","finish","consume","data"].includes(e.kind))for(const x of s.streams)if(x.id!==e.id)assert(JSON.stringify(x)===JSON.stringify(n.streams[x.id]),"stream interference");
      if(!seen.has(JSON.stringify(n)))queue.push(n);
    }
  }
  let s=initial();for(const e of [{kind:"open"},{kind:"open"},{kind:"data",id:0},{kind:"data",id:1},{kind:"cancel",id:0},{kind:"consume",id:1},{kind:"finish",id:1}]){s=transition(s,e);assert(s,"isolation trace")}
  assert(s.streams[0].status==="cancelled"&&s.streams[1].status==="finished","independent completion");
  return {states:seen.size,transitions};
}
console.log("PASS abstract QUIC lifecycle",JSON.stringify(verify()));
