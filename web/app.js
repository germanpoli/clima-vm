"use strict";
const $ = id => document.getElementById(id);
const TZ = "America/Argentina/San_Luis";
const hourMs = 3600000;
const fmt = new Intl.NumberFormat("es-AR", {maximumFractionDigits: 1});
const localDay = new Intl.DateTimeFormat("sv-SE", {timeZone: TZ, year:"numeric", month:"2-digit", day:"2-digit"});
const localHour = new Intl.DateTimeFormat("es-AR", {timeZone: TZ, hour:"2-digit", minute:"2-digit", hourCycle:"h23"});
const localDate = new Intl.DateTimeFormat("es-AR", {timeZone:TZ, weekday:"long", day:"numeric", month:"long", year:"numeric"});
const n = v => Number.isFinite(v) ? fmt.format(v) : "—";
const dateOf = day => new Date(day + "T12:00:00Z");
let capture, all = [], rows = [], selected = 0, kind = "rain";

function points(data) {
    const h = data.forecast.hourly;
    if (data.forecast.utc_offset_seconds !== 0) throw Error("Se esperaba la captura en UTC");
    return h.time.map((time, i) => {
        const end = new Date(time + "Z");
        const start = new Date(+end - hourMs);
        return {end, day:localDay.format(end), hour:localHour.format(end), start:localHour.format(start),
            intervalDay:localDay.format(start), temp:h.temperature_2m[i], rain:h.precipitation[i],
            prob:h.precipitation_probability[i], gust:h.wind_gusts_10m[i], wind:h.wind_speed_10m[i],
            code:h.weather_code[i], past:i < data.request.past_hours};
    });
}

function peak(list,key) {
    return list.filter(r=>Number.isFinite(r[key])).reduce((best,r)=>!best||r[key]>best[key]?r:best,null);
}
function units(v,unit) { return n(v) + " " + unit; }
function renderDay() {
    const day = $("day").value;
    rows = all.filter(r=>r.day===day);
    const intervals = all.filter(r=>r.intervalDay===day);
    const temperatures = rows.map(r=>r.temp).filter(Number.isFinite);
    const mm = intervals.map(r=>r.rain).filter(Number.isFinite);
    const gust = peak(intervals,"gust");
    const storms = intervals.filter(r=>[95,96,99].includes(r.code));
    const today = localDay.format(new Date())===day;
    $("heroDate").textContent = (today?"HOY · ":"") + localDate.format(dateOf(day)).toLocaleUpperCase("es");
    $("max").innerHTML = n(temperatures.length?Math.max(...temperatures):null) + " <small>°C</small>";
    $("min").textContent = "Máxima prevista · mínima " + units(temperatures.length?Math.min(...temperatures):null,"°C");
    $("rain").innerHTML = n(mm.length?mm.reduce((a,b)=>a+b,0):null) + " <small>mm</small>";
    $("rainNote").textContent = "Acumulado previsto · " + mm.length + " de 24 horas";
    $("gust").innerHTML = n(gust?.gust) + " <small>km/h</small>";
    $("gustNote").textContent = gust ? "Prevista entre " + gust.start + " y " + gust.hour : "Sin dato";
    $("storm").textContent = storms.length ? "Prevista" : intervals.length && intervals.every(r=>Number.isFinite(r.code)) ? "Sin señal" : "Sin dato";
    $("stormNote").textContent = storms.length ? "Señal del modelo en " + storms.length + " h" : "Según los códigos horarios disponibles";
    $("rows").replaceChildren(...rows.map(r=>{
        const tr = document.createElement("tr");
        [r.hour,units(r.temp,"°C"),units(r.rain,"mm"),units(r.prob,"%"),units(r.gust,"km/h"),
         r.past?"Previa modelada":"Pronóstico"].forEach(v=>{const td=document.createElement("td");td.textContent=v;tr.append(td);});
        return tr;
    }));
    selected = Math.max(0, rows.indexOf(peak(rows,kind)));
    $("hour").max = rows.length-1;
    renderHour();
}

function renderHour() {
    const r = rows[selected];
    $("hour").value = selected;
    const mode = kind==="rain" ? "Precipitación por hora · mm" : "Ráfaga máxima por hora · km/h";
    $("measure").textContent = mode;
    $("hourDetail").innerHTML = '<p class="hourTitle"><b>'+r.start+'–'+r.hour+' ART</b><small>'+
        (r.past?"Hora previa modelada":"Pronóstico de la captura")+'</small></p><div class="readings">'+
        [["Lluvia",units(r.rain,"mm")],["Prob. de lluvia",units(r.prob,"%")],["Ráfaga",units(r.gust,"km/h")],["Temperatura al cierre",units(r.temp,"°C")]]
        .map(([k,v])=>'<span>'+k+'<b>'+v+'</b></span>').join("")+'</div>';
    draw($("tempChart"),"temp","#a5eac8");
    draw($("detailChart"),kind,kind==="rain"?"#88cbee":"#a5eac8");
}

function draw(canvas,key,color) {
    const w=canvas.clientWidth, h=canvas.clientHeight;
    if(!w||!h||!rows.length) return;
    const dpr=window.devicePixelRatio||1;
    canvas.width=Math.round(w*dpr); canvas.height=Math.round(h*dpr);
    const c=canvas.getContext("2d");
    c.scale(dpr,dpr);
    const left=32, right=w-18, top=16, bottom=h-24;
    const vals=rows.map(r=>r[key]).filter(Number.isFinite);
    if(!vals.length) {c.fillStyle="#acbdbe";c.fillText("Sin datos",left,25);return;}
    const low=key==="temp"?Math.floor(Math.min(...vals)/5)*5:0;
    const high=Math.max(low+1, Math.ceil(Math.max(...vals)/(key==="rain"?2:5))*(key==="rain"?2:5));
    const x=i=>left+(right-left)*(i+.5)/rows.length;
    const y=v=>bottom-(bottom-top)*(v-low)/(high-low);
    c.font='11px "Segoe UI", sans-serif';c.textAlign="right";
    for(let i=0;i<=2;i++){
        const v=low+(high-low)*i/2;
        c.fillStyle="#a9baba";c.fillText(n(v),left-6,y(v)+3);
        c.strokeStyle="#34494d";c.lineWidth=1;c.beginPath();c.moveTo(left,y(v));c.lineTo(right,y(v));c.stroke();
    }
    c.textAlign="center";
    const ticks = new Set([0,...rows.map((r,i)=>i).filter(i=>i>0&&i<rows.length-2&&i%6===0),rows.length-1]);
    for(const i of ticks){c.fillStyle="#afbfbe";c.fillText(rows[i].hour.slice(0,2)+" h",x(i),h-5);}
    if(key==="rain"){
        const bw=Math.max(2,(right-left)/rows.length*.65);
        rows.forEach((r,i)=>{if(Number.isFinite(r.rain)){c.fillStyle=i===selected?"#d5eeff":color;c.fillRect(x(i)-bw/2,y(r.rain),bw,bottom-y(r.rain));}});
    }else{
        c.strokeStyle=color;c.lineWidth=2.5;c.lineJoin="round";c.beginPath();
        let linked=false;
        rows.forEach((r,i)=>{if(!Number.isFinite(r[key])){linked=false;return;}if(linked)c.lineTo(x(i),y(r[key]));else c.moveTo(x(i),y(r[key]));linked=true;});
        c.stroke();
    }
    if(key!=="temp"){
        c.strokeStyle="#d0ded9";c.setLineDash([3,4]);c.beginPath();c.moveTo(x(selected),top);c.lineTo(x(selected),bottom);c.stroke();c.setLineDash([]);
        if(Number.isFinite(rows[selected][key])){c.fillStyle="#f0f5f2";c.beginPath();c.arc(x(selected),y(rows[selected][key]),4,0,Math.PI*2);c.fill();}
    }
}

async function start() {
    const response = await fetch("/api/capture",{cache:"no-store"});
    if(!response.ok) throw Error("No se pudo abrir la captura Bronze.");
    capture = await response.json();
    all = points(capture);
    const days=[...new Set(all.map(r=>r.day))];
    const today=localDay.format(new Date());
    const complete=days.filter(d=>all.filter(r=>r.day===d).length===24 && all.filter(r=>r.intervalDay===d).length===24);
    // El primer día completo posterior a la descarga conserva las 24 h de pronóstico.
    const initial = complete.includes(today)?today:complete.find(d=>d>localDay.format(new Date(capture.fetched_at_utc)))||complete[0]||days[0];
    for(const d of days){const o=new Option(localDate.format(dateOf(d)),d);$("day").add(o);}
    $("day").value=initial;
    const fetched=new Date(capture.fetched_at_utc);
    const stamp=localDate.format(fetched)+" a las "+localHour.format(fetched)+" ART";
    $("status").textContent="Pronóstico de Open-Meteo · Captura del "+stamp;
    $("origin").textContent="Open-Meteo Forecast · modelo solicitado: "+capture.request.models+
        ". Captura del "+stamp+". Punto solicitado: "+capture.request.latitude+", "+capture.request.longitude+
        ". Grilla del modelo: "+capture.forecast.latitude.toFixed(3)+", "+capture.forecast.longitude.toFixed(3)+".";
    $("content").hidden=false; renderDay();
    $("day").addEventListener("change",renderDay);
    $("hour").addEventListener("input",e=>{selected=Number(e.target.value);renderHour();});
    document.querySelectorAll("[data-kind]").forEach(b=>b.addEventListener("click",()=>{
        kind=b.dataset.kind;document.querySelectorAll("[data-kind]").forEach(v=>v.setAttribute("aria-pressed",String(v===b)));renderHour();
    }));
    const chart=$("detailChart");
    chart.addEventListener("click",e=>{const width=chart.clientWidth;selected=Math.max(0,Math.min(rows.length-1,Math.floor((e.clientX-chart.getBoundingClientRect().left-32)/(width-50)*rows.length)));renderHour();});
    chart.addEventListener("keydown",e=>{if(e.key==="ArrowLeft"||e.key==="ArrowRight"){e.preventDefault();selected=Math.max(0,Math.min(rows.length-1,selected+(e.key==="ArrowRight"?1:-1)));renderHour();}});
    new ResizeObserver(()=>{draw($("tempChart"),"temp","#a5eac8");draw(chart,kind,kind==="rain"?"#88cbee":"#a5eac8");}).observe($("content"));
}
start().catch(()=>{$("status").textContent="No se pudo cargar la captura. Verificá el servidor local y los archivos de Bronze.";});
