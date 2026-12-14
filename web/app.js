"use strict";

const $ = (id) => document.getElementById(id);
const TZ = "America/Argentina/San_Luis";
const fmt = new Intl.NumberFormat("es-AR", { maximumFractionDigits: 1 });
const fmtInt = new Intl.NumberFormat("es-AR", { maximumFractionDigits: 0 });
const dateLabelFmt = new Intl.DateTimeFormat("es-AR", {
  weekday: "long",
  day: "numeric",
  month: "long",
  year: "numeric",
  timeZone: "UTC",
});
const localDayFmt = new Intl.DateTimeFormat("sv-SE", {
  timeZone: TZ,
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
});
const localHourFmt = new Intl.DateTimeFormat("es-AR", {
  timeZone: TZ,
  hour: "2-digit",
  hourCycle: "h23",
});
const stampFmt = new Intl.DateTimeFormat("es-AR", {
  day: "2-digit",
  month: "2-digit",
  year: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
  timeZone: TZ,
});

const WMO_LABELS = {
  0: "Despejado",
  1: "Mayormente despejado",
  2: "Parcialmente nublado",
  3: "Nublado",
  45: "Niebla",
  48: "Niebla con escarcha",
  51: "Llovizna leve",
  53: "Llovizna moderada",
  55: "Llovizna intensa",
  61: "Lluvia leve",
  63: "Lluvia moderada",
  65: "Lluvia fuerte",
  80: "Chaparrón leve",
  81: "Chaparrón moderado",
  82: "Chaparrón fuerte",
  95: "Tormenta eléctrica",
  96: "Tormenta con granizo leve",
  99: "Tormenta con granizo fuerte",
};

const RISK_ORDER = { bajo: 0, moderado: 1, alto: 2 };
const CHART_META = {
  probml: { title: "Probabilidad Roca (próx. 3h) · %", key: "prob_tormenta_3h_pct", color: "#dc2626", type: "bar", fixedMax: 100 },
  temp: { title: "Temperatura horaria · °C", key: "temperatura_c", color: "#2563eb", type: "area" },
  rain: { title: "Precipitación horaria · mm", key: "precipitacion_mm", color: "#0284c7", type: "bar" },
  gust: { title: "Ráfagas máximas · km/h", key: "rafaga_kmh", color: "#0d9488", type: "line" },
  cape: { title: "Energía convectiva (CAPE) · J/kg", key: "cape_j_kg", color: "#7c3aed", type: "line" },
  dpres: { title: "Variación de presión (1h) · hPa", key: "delta_presion_1h", color: "#2563eb", type: "delta" },
};

const LOCAL_ZONES = [
  { id: "centro", name: "Villa Mercedes · Centro", short: "Centro", lat: -33.67571, lon: -65.45783, desc: "Casco céntrico de Villa Mercedes" },
  { id: "ribera", name: "Barrio La Ribera", short: "La Ribera", lat: -33.7045, lon: -65.4215, desc: "Zona sureste · margen del Río Quinto" },
  { id: "reynolds", name: "Villa Reynolds · SMN", short: "Villa Reynolds", lat: -33.7297, lon: -65.3878, desc: "Estación oficial SMN (OMM 87448)" },
];

let allRows = [];
let dayRows = [];
let lastPayload = null;
let selected = 0;
let kind = "probml";
let viewMode = localStorage.getItem("clima_vm_mode") === "tecnico" ? "tecnico" : "vecino";
let stormMap = null;
let mapLayerGroup = null;
let zoneMarkers = {};

const n = (v) => (Number.isFinite(v) ? fmt.format(v) : "—");
const nInt = (v) => (Number.isFinite(v) ? fmtInt.format(v) : "—");
const signed = (v, unit = "") => {
  if (!Number.isFinite(v)) return "—";
  return `${v > 0 ? "+" : ""}${fmt.format(v)}${unit ? " " + unit : ""}`;
};
const wmoText = (code) => (code in WMO_LABELS ? WMO_LABELS[code] : `Código WMO ${code ?? "—"}`);

function parseUtc(raw) {
  if (!raw) return null;
  const iso = String(raw).trim().replace(" ", "T");
  return new Date(/[zZ]|[+-]\d\d:?\d\d$/.test(iso) ? iso : `${iso}Z`);
}

function weatherSvg(code, hourStr, size = 44) {
  const hr = parseInt(hourStr, 10);
  const night = hr < 6 || hr >= 21;
  const stroke = 'stroke-linecap="round" stroke-linejoin="round"';

  if (code >= 95) {
    return `<svg viewBox="0 0 48 48" width="${size}" height="${size}" fill="none">
      <path d="M14 29h21a7 7 0 0 0 1-13.9A10 10 0 0 0 16.5 13 8 8 0 0 0 14 29Z" fill="#cbd5e1" stroke="#64748b" stroke-width="2" ${stroke}/>
      <path d="M25 27l-5 8h5l-3 8 9-10h-5l3-6Z" fill="#f59e0b" stroke="#d97706" stroke-width="1.5" ${stroke}/>
    </svg>`;
  }
  if ((code >= 51 && code <= 67) || (code >= 80 && code <= 82)) {
    return `<svg viewBox="0 0 48 48" width="${size}" height="${size}" fill="none">
      <path d="M14 28h21a7 7 0 0 0 1-13.9A10 10 0 0 0 16.5 12 8 8 0 0 0 14 28Z" fill="#dbeafe" stroke="#64748b" stroke-width="2" ${stroke}/>
      <path d="M18 33l-2 5M25 33l-2 6M32 33l-2 5" stroke="#0284c7" stroke-width="2.4" ${stroke}/>
    </svg>`;
  }
  if (code === 3 || code === 45 || code === 48) {
    return `<svg viewBox="0 0 48 48" width="${size}" height="${size}" fill="none">
      <path d="M13 31h22a7.5 7.5 0 0 0 1-14.9A10.5 10.5 0 0 0 16 14a8.5 8.5 0 0 0-3 17Z" fill="#e2e8f0" stroke="#64748b" stroke-width="2" ${stroke}/>
    </svg>`;
  }
  if (code === 1 || code === 2) {
    const orb = night
      ? `<path d="M29 11a8 8 0 1 0 8 8 6.5 6.5 0 0 1-8-8Z" fill="#93c5fd" stroke="#3b82f6" stroke-width="1.8"/>`
      : `<circle cx="30" cy="17" r="7" fill="#fde047" stroke="#eab308" stroke-width="1.8"/>`;
    return `<svg viewBox="0 0 48 48" width="${size}" height="${size}" fill="none">
      ${orb}
      <path d="M13 33h20a6.5 6.5 0 0 0 .8-12.9A9 9 0 0 0 16 18.5 7.5 7.5 0 0 0 13 33Z" fill="#ffffff" stroke="#64748b" stroke-width="2" ${stroke}/>
    </svg>`;
  }
  if (night) {
    return `<svg viewBox="0 0 48 48" width="${size}" height="${size}" fill="none">
      <path d="M28 11a12 12 0 1 0 10 18 9.5 9.5 0 0 1-10-18Z" fill="#bfdbfe" stroke="#2563eb" stroke-width="2" ${stroke}/>
    </svg>`;
  }
  return `<svg viewBox="0 0 48 48" width="${size}" height="${size}" fill="none">
    <circle cx="24" cy="24" r="9" fill="#fde047" stroke="#eab308" stroke-width="2"/>
    <path d="M24 7v4M24 37v4M7 24h4M37 24h4M12 12l3 3M33 33l3 3M36 12l-3 3M15 33l-3 3" stroke="#eab308" stroke-width="2.2" ${stroke}/>
  </svg>`;
}

function explainRisk(r) {
  const reasons = [];
  if (r.codigo_tiempo_wmo >= 95) reasons.push(`código de tormenta (${wmoText(r.codigo_tiempo_wmo)})`);
  else if (r.codigo_tiempo_wmo >= 80) reasons.push(wmoText(r.codigo_tiempo_wmo).toLowerCase());
  if (r.cape_j_kg >= 1500) reasons.push(`CAPE muy alto (${nInt(r.cape_j_kg)} J/kg)`);
  else if (r.cape_j_kg >= 800) reasons.push(`CAPE elevado (${nInt(r.cape_j_kg)} J/kg)`);
  if (r.prob_precipitacion_pct >= 70) reasons.push(`${nInt(r.prob_precipitacion_pct)}% prob. de lluvia`);
  if (r.rafaga_kmh >= 35) reasons.push(`ráfagas de ${n(r.rafaga_kmh)} km/h`);
  if (r.precipitacion_mm >= 5) reasons.push(`${n(r.precipitacion_mm)} mm previstos`);

  if (!reasons.length) return "Sin señales convectivas fuertes ni ráfagas intensas para esta hora.";
  return `Motivo: ${reasons.join(" · ")}.`;
}

function normalizeRow(r) {
  const clean = String(r.hora_valida_local).replace("T", " ");
  const [day, timePart = "00:00:00"] = clean.split(" ");
  const hour = timePart.slice(0, 5);
  return { ...r, day, hour };
}

function peakBy(list, key) {
  return list.filter((r) => Number.isFinite(r[key])).reduce((a, b) => (!a || b[key] > a[key] ? b : a), null);
}

function minBy(list, key) {
  return list.filter((r) => Number.isFinite(r[key])).reduce((a, b) => (!a || b[key] < a[key] ? b : a), null);
}

function formatDayName(day) {
  const text = dateLabelFmt.format(new Date(`${day}T12:00:00Z`));
  return text.charAt(0).toUpperCase() + text.slice(1);
}

function currentLocalDayAndHour() {
  const now = new Date();
  return { day: localDayFmt.format(now), hour: `${localHourFmt.format(now).padStart(2, "0")}:00` };
}

function renderDay() {
  const day = $("day").value;
  dayRows = allRows.filter((r) => r.day === day);
  if (!dayRows.length) return;

  const { day: todayStr, hour: nowHourStr } = currentLocalDayAndHour();
  const isToday = day === todayStr;

  const rainSum = dayRows.reduce((acc, r) => acc + (Number.isFinite(r.precipitacion_mm) ? r.precipitacion_mm : 0), 0);
  const maxProb = peakBy(dayRows, "prob_precipitacion_pct");
  const maxGust = peakBy(dayRows, "rafaga_kmh");
  const maxCape = peakBy(dayRows, "cape_j_kg");
  const minDpres = minBy(dayRows, "delta_presion_1h");

  $("heroDate").textContent = (isToday ? "Hoy · " : "") + formatDayName(day);

  $("kpiRain").innerHTML = `${n(rainSum)} <small>mm</small>`;
  $("kpiRainNote").textContent = maxProb
    ? `Prob. máx. ${nInt(maxProb.prob_precipitacion_pct)}% (${maxProb.hour})`
    : "Sin datos";

  $("kpiGust").innerHTML = `${n(maxGust?.rafaga_kmh)} <small>km/h</small>`;
  $("kpiGustNote").textContent = maxGust ? `Pico previsto a las ${maxGust.hour} h` : "Sin datos";

  $("kpiCape").innerHTML = `${nInt(maxCape?.cape_j_kg)} <small>J/kg</small>`;
  $("kpiCapeNote").textContent = maxCape ? `Máximo a las ${maxCape.hour} h` : "Sin datos";

  $("kpiPres").innerHTML = `${signed(minDpres?.delta_presion_1h)} <small>hPa</small>`;
  $("kpiPresNote").textContent = minDpres ? `Mayor caída en 1h a las ${minDpres.hour} h` : "Sin datos";

  // Pico de riesgo del día (priorizando probabilidad ML si está disponible)
  const worstRow = dayRows.reduce((best, r) => {
    if (!best) return r;
    const pR = Number.isFinite(r.prob_tormenta_3h_pct) ? r.prob_tormenta_3h_pct : -1;
    const pB = Number.isFinite(best.prob_tormenta_3h_pct) ? best.prob_tormenta_3h_pct : -1;
    if (pR >= 0 && pB >= 0 && Math.abs(pR - pB) >= 1) return pR > pB ? r : best;
    const diff = RISK_ORDER[r.nivel_riesgo_tormenta] - RISK_ORDER[best.nivel_riesgo_tormenta];
    if (diff !== 0) return diff > 0 ? r : best;
    return (r.cape_j_kg || 0) > (best.cape_j_kg || 0) ? r : best;
  }, null);

  const highCount = dayRows.filter((r) => r.nivel_riesgo_tormenta === "alto").length;
  const mlPeakStr = Number.isFinite(worstRow?.prob_tormenta_3h_pct) ? ` · ${n(worstRow.prob_tormenta_3h_pct)}% ML` : "";
  $("dayPeakText").textContent = worstRow
    ? `Riesgo ${worstRow.nivel_riesgo_tormenta}${mlPeakStr} a las ${worstRow.hour} h${highCount > 1 ? ` (${highCount} h en alto)` : ""}`
    : "Sin datos";

  const jumpBtn = $("jumpPeakBtn");
  const worstIdx = dayRows.indexOf(worstRow);
  jumpBtn.hidden = worstIdx < 0;
  jumpBtn.onclick = () => {
    selected = worstIdx;
    renderHour(true);
  };

  // Tira horizontal de horas
  $("hourlyStrip").replaceChildren(
    ...dayRows.map((r, i) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "hour-pill" + (isToday && r.hour === nowHourStr ? " is-now" : "");
      btn.setAttribute("role", "option");
      btn.dataset.idx = String(i);
      const probLabel = r.prob_precipitacion_pct >= 15 ? `${nInt(r.prob_precipitacion_pct)}%` : "";
      btn.innerHTML = `
        <span class="hp-time">${isToday && r.hour === nowHourStr ? "Ahora" : r.hour.slice(0, 2) + "h"}</span>
        ${weatherSvg(r.codigo_tiempo_wmo, r.hour, 30)}
        <span class="hp-temp">${nInt(r.temperatura_c)}°</span>
        <span class="hp-prob">${probLabel}</span>
        <i class="dot dot-${r.nivel_riesgo_tormenta}" title="Riesgo ${r.nivel_riesgo_tormenta} de tormenta"></i>
      `;
      btn.addEventListener("click", () => {
        selected = i;
        renderHour(false);
      });
      return btn;
    })
  );

  // Tabla completa
  $("rows").replaceChildren(
    ...dayRows.map((r) => {
      const tr = document.createElement("tr");
      [
        r.hour,
        `${n(r.temperatura_c)} °C (${signed(r.delta_temp_1h)})`,
        `${n(r.presion_nivel_mar_hpa)} hPa (${signed(r.delta_presion_1h)})`,
        `${nInt(r.humedad_relativa_pct)} %`,
        `${n(r.precipitacion_mm)} mm`,
        `${nInt(r.prob_precipitacion_pct)} %`,
        `${n(r.rafaga_kmh)} km/h`,
        `${nInt(r.cape_j_kg)}`,
        Number.isFinite(r.prob_tormenta_3h_pct) ? `${n(r.prob_tormenta_3h_pct)} %` : "—",
        wmoText(r.codigo_tiempo_wmo),
      ].forEach((val) => {
        const td = document.createElement("td");
        td.textContent = val;
        tr.append(td);
      });
      const tdRisk = document.createElement("td");
      tdRisk.innerHTML = `<span class="pill-sm risk-${r.nivel_riesgo_tormenta}">${r.nivel_riesgo_tormenta}</span>`;
      tr.append(tdRisk);
      return tr;
    })
  );

  // Seleccionar la hora ACTUAL si estamos viendo hoy; si no, la hora de mayor riesgo o mediodía
  if (isToday) {
    const nowIdx = dayRows.findIndex((r) => r.hour === nowHourStr);
    selected = nowIdx >= 0 ? nowIdx : dayRows.length - 1;
  } else {
    selected = worstIdx >= 0 ? worstIdx : Math.min(12, dayRows.length - 1);
  }
  renderHour(true);
}

function renderHour(scrollStrip = false) {
  const r = dayRows[selected];
  if (!r) return;

  const { day: todayStr, hour: nowHourStr } = currentLocalDayAndHour();
  const isNow = r.day === todayStr && r.hour === nowHourStr;
  const temps = dayRows.map((x) => x.temperatura_c).filter(Number.isFinite);
  const maxT = temps.length ? Math.max(...temps) : null;
  const minT = temps.length ? Math.min(...temps) : null;

  $("heroIcon").innerHTML = weatherSvg(r.codigo_tiempo_wmo, r.hour, 54);
  $("nowTag").textContent = isNow ? `Ahora · ${r.hour} ART` : `Hora seleccionada · ${r.hour} ART`;
  $("heroTemp").innerHTML = `${n(r.temperatura_c)}<small>°C</small>`;
  $("heroCondition").textContent = wmoText(r.codigo_tiempo_wmo);

  $("heroStats").innerHTML = `
    <span>Máx <b>${n(maxT)}°</b></span>
    <span>Mín <b>${n(minT)}°</b></span>
    <span>Humedad <b>${nInt(r.humedad_relativa_pct)}%</b></span>
    <span>Viento <b>${n(r.viento_kmh)} km/h</b></span>
    <span>Lluvia <b>${n(r.precipitacion_mm)} mm</b> (${nInt(r.prob_precipitacion_pct)}%)</span>
  `;

  $("stormHourTag").textContent = isNow ? `Ahora (${r.hour})` : `${r.hour} ART`;
  const badge = $("riskBadge");
  const mlPct = r.prob_tormenta_3h_pct;
  const effectiveLevel =
    r.nivel_riesgo_tormenta === "alto" || (Number.isFinite(mlPct) && mlPct >= 45)
      ? "alto"
      : r.nivel_riesgo_tormenta === "moderado" || (Number.isFinite(mlPct) && mlPct >= 20)
        ? "moderado"
        : "bajo";
  badge.className = `risk-headline risk-${effectiveLevel}`;
  badge.textContent =
    effectiveLevel === "alto"
      ? "Alerta: posible tormenta fuerte"
      : effectiveLevel === "moderado"
        ? "Atención: tiempo inestable"
        : "Todo tranquilo por ahora";

  if (Number.isFinite(mlPct)) {
    $("mlProbBox").hidden = false;
    $("mlProbValue").textContent = `${n(mlPct)} %`;
    const bar = $("mlProbBar");
    bar.style.width = `${Math.max(2, Math.min(100, mlPct))}%`;
    bar.className = `ml-prob-bar ${mlPct >= 40 ? "ml-alto" : mlPct >= 20 ? "ml-moderado" : "ml-bajo"}`;
    $("mlProbPlain").textContent =
      mlPct >= 40
        ? "Roca detecta probabilidad elevada de tormenta en las próximas 3 horas. Conviene resguardarse y mirar el mapa."
        : mlPct >= 20
          ? "Roca marca señales moderadas: no es seguro que llueva, pero conviene seguir la evolución."
          : "Roca estima probabilidad baja de tormenta en las próximas 3 horas.";
  } else {
    $("mlProbBox").hidden = true;
  }
  $("riskReason").textContent = explainRisk(r);

  // Marcar selección en tira horizontal
  const pills = $("hourlyStrip").querySelectorAll(".hour-pill");
  pills.forEach((p, idx) => p.setAttribute("aria-selected", String(idx === selected)));
  if (scrollStrip && pills[selected]) {
    pills[selected].scrollIntoView({ behavior: "smooth", inline: "center", block: "nearest" });
  }

  // Lecturas detalladas de la hora
  const readings = [
    ["Temperatura", `${n(r.temperatura_c)} °C (${signed(r.delta_temp_1h)})`],
    ["Presión", `${n(r.presion_nivel_mar_hpa)} hPa (${signed(r.delta_presion_1h)})`],
    ["Lluvia / Prob.", `${n(r.precipitacion_mm)} mm · ${nInt(r.prob_precipitacion_pct)}%`],
    ["Ráfagas / Viento", `${n(r.rafaga_kmh)} / ${n(r.viento_kmh)} km/h`],
    ["CAPE", `${nInt(r.cape_j_kg)} J/kg`],
    ["Prob. ML (próx. 3h)", Number.isFinite(r.prob_tormenta_3h_pct) ? `${n(r.prob_tormenta_3h_pct)} %` : "—"],
    ["Punto de rocío", `${n(r.punto_rocio_c)} °C`],
  ];
  $("hourDetail").innerHTML = readings
    .map(([label, val]) => `<div class="reading"><span>${label}</span><b>${val}</b></div>`)
    .join("");

  const meta = CHART_META[kind];
  $("chartTitle").textContent = meta.title;
  drawDetailChart($("detailChart"), meta);
}

function drawDetailChart(canvas, meta) {
  const w = canvas.clientWidth;
  const h = canvas.clientHeight;
  if (!w || !h || !dayRows.length) return;
  const dpr = window.devicePixelRatio || 1;
  canvas.width = Math.round(w * dpr);
  canvas.height = Math.round(h * dpr);
  const ctx = canvas.getContext("2d");
  ctx.scale(dpr, dpr);

  const left = 44, right = w - 16, top = 16, bottom = h - 26;
  const vals = dayRows.map((r) => r[meta.key]).filter(Number.isFinite);
  if (!vals.length) return;

  let low, high;
  if (meta.type === "area") {
    low = Math.floor((Math.min(...vals) - 1) / 2) * 2;
    high = Math.ceil((Math.max(...vals) + 1) / 2) * 2;
  } else if (meta.type === "delta") {
    low = Math.min(-1, Math.floor(Math.min(...vals) * 2) / 2);
    high = Math.max(1, Math.ceil(Math.max(...vals) * 2) / 2);
  } else {
    low = 0;
    high = meta.fixedMax ? Math.max(meta.fixedMax, Math.ceil(Math.max(...vals))) : Math.max(1, Math.ceil(Math.max(...vals) * 1.15));
  }

  const x = (i) => left + ((right - left) * (i + 0.5)) / dayRows.length;
  const y = (v) => bottom - ((bottom - top) * (v - low)) / Math.max(0.1, high - low);

  ctx.font = '11px "Segoe UI", sans-serif';
  ctx.textAlign = "right";
  const ticks = meta.type === "delta" ? [low, 0, high] : [low, (low + high) / 2, high];
  for (const v of ticks) {
    ctx.fillStyle = "#94a3b8";
    ctx.fillText(n(v), left - 8, y(v) + 4);
    ctx.strokeStyle = v === 0 && meta.type === "delta" ? "#cbd5e1" : "#e4ecf5";
    ctx.lineWidth = v === 0 && meta.type === "delta" ? 1.4 : 1;
    ctx.beginPath();
    ctx.moveTo(left, y(v));
    ctx.lineTo(right, y(v));
    ctx.stroke();
  }

  ctx.textAlign = "center";
  ctx.fillStyle = "#94a3b8";
  dayRows.forEach((r, i) => {
    if (i === 0 || i === dayRows.length - 1 || i % 3 === 0) {
      ctx.fillText(`${r.hour.slice(0, 2)}h`, x(i), h - 6);
    }
  });

  if (meta.type === "bar" || meta.type === "delta") {
    const bw = Math.max(5, ((right - left) / dayRows.length) * 0.55);
    const zeroY = y(0);
    dayRows.forEach((r, i) => {
      const v = r[meta.key];
      if (!Number.isFinite(v)) return;
      const topY = v >= 0 ? y(v) : zeroY;
      const barH = Math.max(1.5, Math.abs(y(v) - zeroY));
      const base = meta.type === "delta" ? (v < 0 ? "#dc2626" : "#0d9488") : meta.color;
      ctx.fillStyle = i === selected ? base : `${base}78`;
      ctx.fillRect(x(i) - bw / 2, topY, bw, barH);
    });
  } else {
    if (meta.type === "area") {
      const grad = ctx.createLinearGradient(0, top, 0, bottom);
      grad.addColorStop(0, "rgba(37, 99, 235, 0.18)");
      grad.addColorStop(1, "rgba(37, 99, 235, 0.0)");
      ctx.beginPath();
      dayRows.forEach((r, i) => (i === 0 ? ctx.moveTo(x(i), y(r[meta.key])) : ctx.lineTo(x(i), y(r[meta.key]))));
      ctx.lineTo(x(dayRows.length - 1), bottom);
      ctx.lineTo(x(0), bottom);
      ctx.closePath();
      ctx.fillStyle = grad;
      ctx.fill();
    }
    ctx.strokeStyle = meta.color;
    ctx.lineWidth = 2.6;
    ctx.lineJoin = "round";
    ctx.beginPath();
    let linked = false;
    dayRows.forEach((r, i) => {
      const v = r[meta.key];
      if (!Number.isFinite(v)) {
        linked = false;
        return;
      }
      if (linked) ctx.lineTo(x(i), y(v));
      else ctx.moveTo(x(i), y(v));
      linked = true;
    });
    ctx.stroke();
  }

  ctx.strokeStyle = "#94a3b8";
  ctx.setLineDash([3, 4]);
  ctx.beginPath();
  ctx.moveTo(x(selected), top);
  ctx.lineTo(x(selected), bottom);
  ctx.stroke();
  ctx.setLineDash([]);

  const selVal = dayRows[selected]?.[meta.key];
  if (Number.isFinite(selVal)) {
    ctx.fillStyle = "#ffffff";
    ctx.strokeStyle = meta.color;
    ctx.lineWidth = 2.5;
    ctx.beginPath();
    ctx.arc(x(selected), y(selVal), 5, 0, Math.PI * 2);
    ctx.fill();
    ctx.stroke();
  }
}

function updateFreshness(captureDate) {
  const pill = $("freshnessPill");
  if (!captureDate) {
    pill.textContent = "Sin fecha de captura";
    pill.className = "freshness-pill";
    return;
  }
  const mins = Math.max(0, Math.round((Date.now() - captureDate.getTime()) / 60000));
  if (mins < 60) {
    pill.textContent = mins <= 2 ? "Actualizado recién" : `Captura de hace ${mins} min`;
    pill.className = "freshness-pill fresh";
  } else {
    const hrs = Math.round(mins / 60);
    pill.textContent = `Captura de hace ${hrs} h`;
    pill.className = hrs <= 3 ? "freshness-pill fresh" : "freshness-pill stale";
  }
}

function parseGeoRssPolygon(polyStr) {
  if (!polyStr) return [];
  const nums = String(polyStr).trim().split(/\s+/).map(Number).filter(Number.isFinite);
  if (nums.length < 6 || nums.length % 2 !== 0) return [];
  const pts = [];
  for (let i = 0; i < nums.length; i += 2) pts.push([nums[i], nums[i + 1]]);
  return pts;
}

function pointInPolygon(lat, lon, pts) {
  if (!pts.length) return false;
  let inside = false;
  for (let i = 0, j = pts.length - 1; i < pts.length; j = i++) {
    const [yi, xi] = pts[i];
    const [yj, xj] = pts[j];
    const intersect = (yi > lat) !== (yj > lat) && lon < ((xj - xi) * (lat - yi)) / (yj - yi) + xi;
    if (intersect) inside = !inside;
  }
  return inside;
}

function isAcpActive(acp) {
  const dt = parseUtc(acp.emitido_utc);
  return Boolean(dt && Date.now() - dt.getTime() <= 3 * 3600 * 1000);
}

function renderMapAndZones(smn) {
  const acpAll = smn?.acp_recent || smn?.acp_villa_mercedes || [];
  const showRecent = $("showRecentAcpToggle")?.checked;
  const activeAcps = acpAll.filter(isAcpActive);
  const displayedAcps = showRecent ? acpAll : activeAcps;
  const obs = smn?.latest_observation;

  // Evaluar cada zona local (Centro, La Ribera, Villa Reynolds) contra los polígonos mostrados
  const zoneStatus = LOCAL_ZONES.map((z) => {
    const hits = displayedAcps.filter((a) => pointInPolygon(z.lat, z.lon, parseGeoRssPolygon(a.poligono_georss)));
    const activeHits = hits.filter(isAcpActive);
    return { ...z, hits, activeHits };
  });

  $("zoneChips").replaceChildren(
    ...zoneStatus.map((z) => {
      const btn = document.createElement("button");
      btn.type = "button";
      const cls = z.activeHits.length ? "zone-alto" : z.hits.length ? "zone-moderado" : "zone-bajo";
      btn.className = `zone-chip ${cls}`;
      const statusTxt = z.activeHits.length
        ? `Aviso SMN N° ${z.activeHits[0].aviso_numero} vigente`
        : z.hits.length
          ? `Alcanzada por ACP N° ${z.hits[0].aviso_numero} (reciente)`
          : "Sin aviso SMN activo";
      btn.innerHTML = `
        <span class="zc-head"><i class="dot ${
          z.activeHits.length ? "dot-alto" : z.hits.length ? "dot-moderado" : "dot-bajo"
        }"></i><strong>${z.short}</strong></span>
        <span class="zc-status">${statusTxt}</span>
      `;
      btn.addEventListener("click", () => {
        if (stormMap && zoneMarkers[z.id]) {
          stormMap.flyTo([z.lat, z.lon], 13, { duration: 0.6 });
          zoneMarkers[z.id].openPopup();
        }
      });
      return btn;
    })
  );

  $("mapFootnote").textContent = activeAcps.length
    ? `Hay ${activeAcps.length} aviso(s) oficial(es) SMN vigente(s). Los polígonos rojos marcan el epicentro oficial de tormenta/granizo.`
    : showRecent && displayedAcps.length
      ? `Mostrando ${displayedAcps.length} aviso(s) SMN registrados recientemente en naranja punteado (como referencia histórica de trayectoria). No hay avisos vigentes en este momento.`
      : "No hay avisos oficiales a corto plazo (ACP) vigentes en este momento sobre Villa Mercedes. Activá la casilla superior para ver el polígono del último aviso registrado (ej. tormenta del 12/12).";

  if (typeof window.L === "undefined") return;
  if (!stormMap) {
    stormMap = L.map("stormMap", { scrollWheelZoom: false }).setView([-33.698, -65.425], 12);
    L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
      attribution: "&copy; OpenStreetMap · Datos SMN &amp; Roca",
      maxZoom: 17,
    }).addTo(stormMap);
    mapLayerGroup = L.layerGroup().addTo(stormMap);
  }
  mapLayerGroup.clearLayers();
  zoneMarkers = {};

  // Polígonos GeoRSS reales del SMN
  displayedAcps.forEach((a) => {
    const pts = parseGeoRssPolygon(a.poligono_georss);
    if (!pts.length) return;
    const active = isAcpActive(a);
    const poly = L.polygon(pts, {
      color: active ? "#dc2626" : "#d97706",
      fillColor: active ? "#ef4444" : "#f59e0b",
      fillOpacity: active ? 0.24 : 0.14,
      weight: active ? 2.5 : 1.8,
      dashArray: active ? null : "6 6",
    }).addTo(mapLayerGroup);
    const dt = parseUtc(a.emitido_utc);
    poly.bindPopup(
      `<strong>ACP SMN N° ${a.aviso_numero}</strong> (${active ? "Vigente" : "Referencia reciente"})<br>` +
        `${dt ? stampFmt.format(dt) + " ART" : a.emitido_local}<br>` +
        `${a.fenomeno || a.titulo}<br>` +
        `<small>${a.zonas_afectadas_texto || ""}</small>`
    );
  });

  // Marcadores de Centro, La Ribera y Villa Reynolds
  zoneStatus.forEach((z) => {
    const color = z.activeHits.length ? "#dc2626" : z.hits.length ? "#d97706" : "#2563eb";
    const marker = L.circleMarker([z.lat, z.lon], {
      radius: 9,
      color: "#ffffff",
      weight: 2.5,
      fillColor: color,
      fillOpacity: 0.95,
    }).addTo(mapLayerGroup);
    let extra = z.desc;
    if (z.id === "reynolds" && obs) {
      extra += `<br><b>Medido SMN:</b> ${n(obs.temperatura_c)} °C · ${obs.tiempo_presente} · Viento ${obs.viento_direccion_texto || ""} ${nInt(obs.viento_kmh)} km/h`;
    }
    marker.bindPopup(`<strong>${z.name}</strong><br>${extra}`);
    marker.bindTooltip(z.short, { direction: "top", offset: [0, -8] });
    zoneMarkers[z.id] = marker;
  });
}

function renderEvaluation(evalRows) {
  const card = $("evalCard");
  if (!evalRows || !evalRows.length) {
    card.hidden = true;
    return;
  }
  card.hidden = false;
  const briers = evalRows.map((r) => r.brier_hora_ml).filter(Number.isFinite);
  const avgBrier = briers.length ? briers.reduce((a, b) => a + b, 0) / briers.length : null;
  $("evalSummaryBadge").textContent = `${evalRows.length} h evaluadas${
    Number.isFinite(avgBrier) ? ` · Brier vivo: ${avgBrier.toFixed(4)}` : ""
  }`;
  $("evalRows").replaceChildren(
    ...evalRows.map((r) => {
      const tr = document.createElement("tr");
      const h = String(r.hora_valida_local || "").replace("T", " ").slice(0, 16);
      [
        h,
        `${n(r.temperatura_c)} vs ${n(r.obs_temperatura_c)} °C (${signed(r.error_temp_c)})`,
        Number.isFinite(r.prob_tormenta_3h_pct) ? `${n(r.prob_tormenta_3h_pct)} %` : "—",
        r.obs_tiempo_presente || "—",
        r.tuvo_acp_villa_mercedes ? "Sí" : "No",
        Number.isFinite(r.brier_hora_ml) ? r.brier_hora_ml.toFixed(4) : "—",
      ].forEach((val) => {
        const td = document.createElement("td");
        td.textContent = val;
        tr.append(td);
      });
      return tr;
    })
  );
}

function applyViewMode(mode) {
  viewMode = mode === "tecnico" ? "tecnico" : "vecino";
  localStorage.setItem("clima_vm_mode", viewMode);
  const isTech = viewMode === "tecnico";
  $("modeVecinoBtn").setAttribute("aria-pressed", String(!isTech));
  $("modeTecnicoBtn").setAttribute("aria-pressed", String(isTech));
  $("technicalSection").hidden = !isTech;
  $("techTeaser").hidden = isTech;
  if (isTech && dayRows.length) {
    requestAnimationFrame(() => drawDetailChart($("detailChart"), CHART_META[kind]));
  }
}

function renderSmn(smn) {
  const card = $("smnCard");
  const banner = $("acpBanner");
  const obs = smn?.latest_observation;
  const acps = smn?.acp_villa_mercedes || [];

  // Banner oficial si hay un ACP emitido en las últimas 3 horas para Villa Mercedes
  const activeAcp = acps.find((a) => {
    const dt = parseUtc(a.emitido_utc);
    return dt && Date.now() - dt.getTime() <= 3 * 3600 * 1000;
  });
  if (activeAcp) {
    banner.hidden = false;
    const dt = parseUtc(activeAcp.emitido_utc);
    banner.innerHTML = `<strong>Aviso a Corto Plazo SMN N° ${activeAcp.aviso_numero} (vigente · ${
      dt ? stampFmt.format(dt) + " ART" : activeAcp.emitido_local
    }):</strong> ${activeAcp.fenomeno || activeAcp.titulo}.`;
  } else {
    banner.hidden = true;
  }

  if (!obs && !acps.length) {
    card.hidden = true;
    return;
  }
  card.hidden = false;
  if (obs) {
    $("smnWeatherTitle").textContent = `${n(obs.temperatura_c)} °C · ${obs.tiempo_presente || "Sin detalle"}`;
    const obsTime = String(obs.hora_observacion_local || "").replace("T", " ").slice(0, 16);
    $("smnTimeBadge").textContent = `Medido ${obsTime} ART`;
    $("smnTimeBadge").className = `freshness-pill ${obs.indica_tormenta ? "stale" : "fresh"}`;
    $("smnStats").innerHTML = `
      <div class="smn-stat"><span>Humedad</span><b>${nInt(obs.humedad_relativa_pct)} %</b></div>
      <div class="smn-stat"><span>Viento</span><b>${obs.viento_direccion_texto || "—"} ${nInt(obs.viento_kmh)} km/h</b></div>
      <div class="smn-stat"><span>Presión estación</span><b>${n(obs.presion_hpa)} hPa</b></div>
      <div class="smn-stat"><span>Visibilidad</span><b>${n(obs.visibilidad_km)} km</b></div>
    `;
  }
  if (acps.length) {
    const last = acps[0];
    const dt = parseUtc(last.emitido_utc);
    $("smnAcpNote").textContent = `Último ACP oficial SMN para Villa Mercedes: N° ${last.aviso_numero} (${
      dt ? stampFmt.format(dt) + " ART" : last.emitido_local
    }) — ${last.fenomeno || last.titulo}.`;
  } else {
    $("smnAcpNote").textContent = "Sin avisos a muy corto plazo (ACP) registrados para Villa Mercedes.";
  }
}

async function loadGold(refresh = false) {
  const btn = $("refreshBtn");
  btn.disabled = true;
  $("status").hidden = true;

  try {
    const res = await fetch(`/api/gold${refresh ? "?refresh=1" : ""}`, { cache: "no-store" });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Error al consultar /api/gold");

    allRows = data.rows.map(normalizeRow);
    const days = [...new Set(allRows.map((r) => r.day))];
    const prevDay = $("day").value;
    const { day: todayStr } = currentLocalDayAndHour();
    $("day").replaceChildren(...days.map((d) => new Option(formatDayName(d), d)));

    const initial = days.includes(prevDay) ? prevDay : days.includes(todayStr) ? todayStr : days[0];
    $("day").value = initial;

    const src = data.source;
    lastPayload = data;
    const captureDate = parseUtc(src.latest_capture_utc);
    const loadedDate = parseUtc(src.loaded_at_utc);
    updateFreshness(captureDate);
    renderSmn(data.smn);
    renderMapAndZones(data.smn);
    renderEvaluation(data.evaluation);

    $("originMeta").textContent = `Databricks · ${src.table} (${src.row_count} filas)${
      src.ml_model ? ` · Modelo Roca (${src.ml_model})` : ""
    } + SMN Silver vía ${src.warehouse_name}. Última captura Open-Meteo: ${
      captureDate ? stampFmt.format(captureDate) + " ART" : "—"
    }.`;
    $("refreshMeta").textContent = `Leído desde Gold: ${loadedDate ? stampFmt.format(loadedDate) + " ART" : "—"}`;

    $("content").hidden = false;
    applyViewMode(viewMode);
    renderDay();
    if (stormMap) setTimeout(() => stormMap.invalidateSize(), 150);
  } catch (err) {
    $("status").hidden = false;
    $("status").textContent = `No se pudo leer Databricks Gold: ${err.message}`;
  } finally {
    btn.disabled = false;
  }
}

function bindEvents() {
  $("day").addEventListener("change", renderDay);
  $("refreshBtn").addEventListener("click", () => loadGold(true));
  $("modeVecinoBtn").addEventListener("click", () => applyViewMode("vecino"));
  $("modeTecnicoBtn").addEventListener("click", () => applyViewMode("tecnico"));
  $("openTechBtn").addEventListener("click", () => {
    applyViewMode("tecnico");
    $("technicalSection").scrollIntoView({ behavior: "smooth", block: "start" });
  });
  $("showRecentAcpToggle").addEventListener("change", () => {
    if (lastPayload) renderMapAndZones(lastPayload.smn);
  });

  document.querySelectorAll("[data-kind]").forEach((btn) => {
    btn.addEventListener("click", () => {
      kind = btn.dataset.kind;
      document.querySelectorAll("[data-kind]").forEach((b) => b.setAttribute("aria-pressed", String(b === btn)));
      renderHour(false);
    });
  });

  const chart = $("detailChart");
  chart.addEventListener("click", (e) => {
    const rect = chart.getBoundingClientRect();
    const idx = Math.floor(((e.clientX - rect.left - 44) / Math.max(1, chart.clientWidth - 60)) * dayRows.length);
    selected = Math.max(0, Math.min(dayRows.length - 1, idx));
    renderHour(true);
  });
  chart.addEventListener("keydown", (e) => {
    if (e.key === "ArrowLeft" || e.key === "ArrowRight") {
      e.preventDefault();
      selected = Math.max(0, Math.min(dayRows.length - 1, selected + (e.key === "ArrowRight" ? 1 : -1)));
      renderHour(true);
    }
  });

  new ResizeObserver(() => {
    if (dayRows.length) drawDetailChart($("detailChart"), CHART_META[kind]);
  }).observe($("content"));
}

bindEvents();
loadGold(false);
