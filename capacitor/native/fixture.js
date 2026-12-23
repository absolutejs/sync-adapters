var input={key:"k",marker:"sync47:k",id:"worker1",until:200000,now:1,retry:true,m:[["id",JSON.stringify({attempts:0,operationId:"id",name:"save",args:{a:1}})]],c:[["room",JSON.stringify({headlessKey:"id",collection:"room",version:0,rows:[]})]]};
function run(){return JSON.parse(transition(JSON.stringify(input)));}
var first=run();
input.m[0][1]=first.changes[0][2];
if(JSON.parse(run().body).mutations.length!==0)throw Error("duplicate");
input.body=first.body;input.baseText=first.baseText;
input.response=JSON.stringify({version:2,sessionKey:"k",mutations:[{operationId:"id",status:"ack"}],pulls:[{id:"room",type:"snapshot",rows:[{id:2}],version:2,cursor:"c"}]});
var changes=run().changes;
if(changes.length!==2||changes[0][2]!==""||JSON.parse(changes[1][2]).rows[0].id!==2)throw Error("commit");
input.marker="revoked";
var denied=false;try{run();}catch(err){denied=true;}
if(!denied)throw Error("revoked");
input.marker="sync47:k";input.now=70000;input.id="second";delete input.body;
if(JSON.parse(run().body).mutations.length!==1)throw Error("recovery");
input.retry=false;
if(!JSON.parse(run().changes[0][2]).held)throw Error("quarantine");
"ok";
