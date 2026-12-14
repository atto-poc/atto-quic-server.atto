// Bounded cross-check for highest-offset connection charge, including sparse delivery.
// Only mathematical byte counts, not actual packet decoding or protocol compliance.
function ok(b,m){if(!b)throw Error(m)}
function verify(){let admitted=0,denied=0,dupes=0,mutants=0;for(let high=0;high<=8;high++)for(let other=0;other<=8;other++)for(let limit=0;limit<=16;limit++){if(high+other>limit)continue;for(let end=0;end<=8;end++){let delta=Math.max(high,end)-high,charge=high+other;let next=charge+delta;if(next>limit){denied++;continue}ok(next===Math.max(high,end)+other&&next>=charge&&next<=limit,"offset accounting");if(end<=high){ok(delta===0,"duplicate credit");dupes++}if(charge+end!==next)mutants++;admitted++}}ok(admitted&&denied&&dupes&&mutants,"nonvacuity");return {admitted,denied,dupes,mutants}}
console.log("PASS offset accounting projection",JSON.stringify(verify()));
