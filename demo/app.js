"use strict";
const el = id => document.getElementById(id);
const fmt = (n, digits=0) => n.toLocaleString("tr-TR",{maximumFractionDigits:digits});
function bars(id,rows,digits=0,unit=""){
  const max = Math.max(...rows.map(r=>r[1]), 0.000001);
  el(id).replaceChildren();
  for (const [label,value] of rows) {
    const row=document.createElement("div"), bar=document.createElement("i"), val=document.createElement("span");
    row.className="row";bar.style.width=100*value/max+"%";val.textContent=fmt(value,digits)+unit;
    row.append(label,bar,val);el(id).append(row);
  }
}
for (const [label,v] of [["Ölçülen varış",data.n],["Rötar > 15 dk",data.late],["Havalimanı",data.hubs.length],["Yönlü rota",data.routes.length]]) {
  const box=document.createElement("div"), n=document.createElement("strong");
  n.textContent=fmt(v);box.append(n,label);el("kpi").append(box);
}
bars("routes",data.routes.filter(r=>r[2]>=100).sort((a,b)=>b[3]-a[3]).slice(0,7).map(r=>[r[0]+" → "+r[1],r[3]]),2," dk");
bars("carriers",data.carriers.slice(0,7).map(r=>[r[0],r[2]]));
bars("scores",["ROC-AUC","Kesinlik","Duyarlılık"].map((v,i)=>[v,data.metrics[i]]),3);
function rank(){
  const k=Number(el("order").value);
  bars("hubs",[...data.hubs].sort((a,b)=>b[k]-a[k]).slice(0,7).map(r=>[r[0],r[k]]),6);
}
function times(){
  const days=["Pazartesi","Salı","Çarşamba","Perşembe","Cuma","Cumartesi","Pazar"];
  bars("times",el("period").selectedIndex ? data.hourly.map((v,i)=>[i+".00",v]).sort((a,b)=>b[1]-a[1]).slice(0,7) : data.daily.map((v,i)=>[days[i],v]),2," dk");
}
el("order").onchange=rank;el("period").onchange=times;rank();times();
const graph=new Map();
for (const code of data.hubs.map(r=>r[0]).sort()){
  graph.set(code,[]);
  for(const id of ["from","to"]) el(id).add(new Option(code,code));
}
for(const [a,b] of data.routes) graph.get(a).push(b);
for(const list of graph.values()) list.sort();
function shortest(a,b){
  const seen=new Set([a]), queue=[[a]];
  for(const path of queue){
    const last=path.at(-1);
    if(last===b)return path;
    for(const next of graph.get(last))if(!seen.has(next)){seen.add(next);queue.push([...path,next]);}
  }
  return [];
}
function update(){
  const path=shortest(el("from").value,el("to").value);
  el("path").textContent=path.length ? path.join(" → ")+"　·　"+Math.max(0,path.length-2)+" aktarma":"Bağlantı bulunamadı";
}
el("from").value="GST";el("to").value="ATL";el("from").onchange=el("to").onchange=update;update();
let pos=0,timer=null,critical=0;
function stop(){clearInterval(timer);timer=null;el("play").textContent="Başlat";}
function tick(){
  const [t,a,b,d]=data.events[pos++];
  const delays=data.events.slice(0,pos).filter(r=>r[1]===a && r[0]>t-3600000);
  const avg=delays.reduce((sum,r)=>sum+Math.max(0,r[3]),0)/delays.length;
  el("feed").textContent=new Date(t).toISOString().slice(11,16)+" UTC · "+a+" → "+b+" · "+Math.max(0,d)+" dk gecikme. "+a+" son 60 dakika ortalaması "+fmt(avg,1)+" dk ("+delays.length+" kalkış).";
  if(d>60)el("alert").textContent="Kritik rötar #"+(++critical)+" · "+a+" → "+b+" · "+d+" dk";
  if(pos===data.events.length)stop();
}
function reset(){stop();pos=critical=0;el("alert").textContent="";tick();}
el("reset").onclick=reset;
el("play").onclick=()=>{if(timer)return stop();if(pos===data.events.length)reset();timer=setInterval(tick,550);el("play").textContent="Duraklat";};
reset();
