// Generated from native/protocol.js by native/generate.mjs
let nativeProtocol = #"""
// Pure native worker transition. The caller holds SQLite's writer lock for each step.
// Keep ES5 syntax for Android Rhino. No host objects or executable page input.
function transition(input) {
  "use strict";
  var x=JSON.parse(input), now=x.now, key=x.key, next=[], i;
  function check(b){if(!b) throw new Error("Invalid background transaction");}
  function same(a,b){return JSON.stringify(a)===JSON.stringify(b);}
  function parse(pair){return JSON.parse(pair[1]);}
  function find(list,id){var a=list.filter(function(p){return p[0]===id;});check(a.length===1);return parse(a[0]);}
  function put(kind,id,r){next.push([kind,id,r?JSON.stringify(r):"",r?(kind==="mutation"?r.name:r.collection):""]);}
  function binding(r){return JSON.stringify([key,r.operationId,r.name,r.args,r.owner]);}
  function hold(r){r.held=true;r.state="dead-letter";r.deadLetteredAt=now;put("mutation",r.operationId,r);}
  var batch=x.body ? JSON.parse(x.body):null;
  check(x.marker==="sync47:"+key && x.until>now);
  if(!batch){
    batch={version:2,sessionKey:key,mutations:[],pulls:[]};
    x.m.forEach(function(pair){
      var r=parse(pair),id=pair[0];
      check(r.operationId===id && typeof r.name==="string" && r.name.length>0);
      if(r.held||r.state==="dead-letter"||r.nextAttemptAt>now||batch.mutations.length>=20)return;
      if(r.claim && r.claim.until>now)return;
      var request=binding(r);
      if((r.claim && (!x.retry||!r.claim.retry||request!==r.claim.request))||r.attempts>=5){hold(r);return;}
      check(typeof r.attempts==="number" && r.attempts>=0);
      r.attempts++;delete r.nextAttemptAt;
      r.claim={request:request,id:x.id+":"+batch.mutations.length,until:now+60000,retry:x.retry===true};
      put("mutation",id,r);
      batch.mutations.push({operationId:id,name:r.name,args:r.args});
    });
    x.c.forEach(function(pair){
      var r=parse(pair);
      if(r.headlessKey!=="id"||!r.collection||batch.pulls.length>=20)return;
      // Request complete snapshots. Never apply an incremental delta to a different base.
      batch.pulls.push({id:pair[0],collection:r.collection,params:r.params});
    });
    if(!batch.mutations.length&&!batch.pulls.length)return JSON.stringify({changes:next});
    return JSON.stringify({changes:next,body:JSON.stringify(batch),baseText:JSON.stringify(batch.pulls.map(function(p){return find(x.c,p.id);}))});
  }
  check(batch.sessionKey===key);
  var reply=x.response?JSON.parse(x.response):null; x.base=JSON.parse(x.baseText);
  if(reply)check(reply.version===2 && reply.sessionKey===key && Array.isArray(reply.mutations) && reply.mutations.length===batch.mutations.length && Array.isArray(reply.pulls) && reply.pulls.length===batch.pulls.length);
  function outcome(items,k,id){var a=items.filter(function(v){return v[k]===id;});check(a.length===1);return a[0];}
  batch.mutations.forEach(function(m,j){
    var r=find(x.m,m.operationId);
    check(!r.held && r.state!=="dead-letter" && r.claim && r.claim.id===x.id+":"+j && r.claim.until>now && r.claim.request===binding(r) && r.name===m.name && same(r.args,m.args));
    if(reply){
      var result=outcome(reply.mutations,"operationId",m.operationId);
      check(result.status==="ack"||result.status==="reject");
      if(result.status==="ack")put("mutation",m.operationId,null);else hold(r);
    }
  });
  batch.pulls.forEach(function(p,j){
    var r=find(x.c,p.id);
    check(r.collection===p.collection && same(r.params,p.params));
    if(!reply){check(same(r,x.base[j]));return;}
    var v=outcome(reply.pulls,"id",p.id);
    if(v.type==="error"||!same(r,x.base[j]))return;
    check(v.type==="snapshot" && Array.isArray(v.rows) && typeof v.cursor==="string" && typeof v.version==="number" && v.version>=0 && v.version<=9007199254740991 && Math.floor(v.version)===v.version);
    r.rows=v.rows;r.cursor=v.cursor;r.version=v.version;
    put("collection",p.id,r);
  });
  return JSON.stringify({changes:next});
}



"""#
