// node tests/demo.test.cjs
const fs = require("node:fs"), vm = require("node:vm"), assert = require("node:assert/strict");
const html = fs.readFileSync("demo/index.html","utf8");
function element(){return {append(){},add(){},replaceChildren(){},style:{},value:"3"};}
const nodes = Object.fromEntries([...html.matchAll(/id="(\w+)"/g)].map(m=>[m[1],element()]));
const ctx=vm.createContext({document:{getElementById:id=>nodes[id],createElement:element},
  Option:function(){},clearInterval(){},setInterval:()=>1,assert});
for (const file of ["data","app"]) vm.runInContext(fs.readFileSync("demo/"+file+".js","utf8"),ctx);
vm.runInContext(`
assert.equal(data.late,515289);
assert.equal(data.n,2913802);
assert.equal(data.routes.length,7765);
assert.equal(graph.size,380);
assert.equal(shortest("GST","ATL").join("-"),"GST-JNU-ANC-ATL");
assert.equal(shortest("ATL","ATL").length,1);
assert.equal(shortest("ANC","ATL").length,2);
el("to").value="JNU";update();assert.match(el("path").textContent,/0 aktarma/);
el("period").selectedIndex=1;times();
el("order").value="2";rank();
el("play").onclick();assert.ok(timer);el("play").onclick();assert.equal(timer,null);
while(pos<data.events.length)tick();
assert.equal(critical,data.events.filter(r=>r[3]>60).length);
assert.ok(critical>0);
reset();assert.equal(pos,1);
`,ctx);
console.log("OK: data, routes, charts, playback, alerts, reset");
