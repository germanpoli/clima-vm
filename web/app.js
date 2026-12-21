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
const DEFAULT_POLICY = { version: "v1", ml_moderate_pct: 20, ml_high_pct: 40 };
const SMN_ACP_URL = "https://www.smn.gob.ar/avisos_a_corto_plazo";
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
let currentPolicy = { ...DEFAULT_POLICY };
let lastLoadedDay = null;
let selected = 0;
let kind = "probml";
let viewMode = localStorage.getItem("clima_vm_mode") === "tecnico" ? "tecnico" : "vecino";
let stormMap = null;
let mapLayerGroup = null;
let radarTileLayer = null;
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

function nextDayIso(day) {
  const dt = new Date(`${day}T00:00:00Z`);
  dt.setUTCDate(dt.getUTCDate() + 1);
  return dt.toISOString().slice(0, 10);
}

function rainIntervalLabel(hourStr) {
  const hr = parseInt(String(hourStr).slice(0, 2), 10);
  if (!Number.isFinite(hr)) return "";
  const start = (hr + 23) % 24;
  return `${String(start).padStart(2, "0")}–${String(hr).padStart(2, "0")} h`;
}

function computeDailyRain(day, rows) {
  // En Open-Meteo la precipitación de H:00 corresponde a la hora precedente (H-1..H).
  // Para el día D se suman 01:00..23:00 de D y 00:00 de D+1 (tramo 23–00 de D).
  const nextDay = nextDayIso(day);
  const matching = rows.filter(
    (r) =>
      Number.isFinite(r.precipitacion_mm) &&
      ((r.day === day && r.hour !== "00:00") || (r.day === nextDay && r.hour === "00:00"))
  );
  const totalMm = matching.reduce((acc, r) => acc + r.precipitacion_mm, 0);
  return { totalMm, coveredHours: matching.length };
}

function primaryStormPct(r) {
  if (Number.isFinite(r?.prob_roca_inicio_3h_pct)) return r.prob_roca_inicio_3h_pct;
  if (Number.isFinite(r?.prob_tormenta_3h_pct)) return r.prob_tormenta_3h_pct;
  return null;
}

function renderOutlook6h(outlook) {
  const card = $("outlook6hCard");
  if (!card) return;
  if (!outlook) {
    card.hidden = true;
    return;
  }
  card.hidden = false;
  $("outlook6hHeadline").textContent = outlook.headline || "Resumen para las próximas 6 horas";

  // 1) Tormenta
  const storm = outlook.storm || {};
  const stormLevel = storm.level === "alto" ? "alto" : storm.level === "moderado" ? "moderado" : "bajo";
  $("outlookStormPill").className = `pill-sm risk-${stormLevel}`;
  $("outlookStormPill").textContent = storm.level === "sin_datos" ? "Sin datos" : stormLevel;
  $("outlookStormValue").textContent = Number.isFinite(storm.prob_pct) ? `${n(storm.prob_pct)} %` : "—";
  $("outlookStormNote").textContent = Number.isFinite(storm.prob_pct)
    ? `Mayor chance cerca de las ${storm.peak_hour_local || "—"} h.`
    : "Sin datos de tormenta para las próximas 6 h.";

  // 2) Lluvia / Paraguas
  const rain = outlook.rain || {};
  const rainLevel = rain.level === "alto" ? "alto" : rain.level === "moderado" ? "moderado" : "bajo";
  $("outlookRainPill").className = `pill-sm risk-${rainLevel}`;
  $("outlookRainPill").textContent = rainLevel;
  $("outlookRainValue").textContent = Number.isFinite(rain.prob_max_pct)
    ? `${nInt(rain.prob_max_pct)} %${Number.isFinite(rain.total_mm) ? ` · ${n(rain.total_mm)} mm` : ""}`
    : "—";
  $("outlookRainNote").textContent = rain.advice || "Revisá la evolución horaria.";

  // 3) Granizo (en lenguaje cotidiano para Modo Simple; detalle técnico solo en Modo Técnico)
  const hail = outlook.hail || {};
  const hailClass =
    hail.level === "aviso_oficial" || hail.level === "alto"
      ? "alto"
      : hail.level === "moderado"
        ? "moderado"
        : "bajo";
  $("outlookHailPill").className = `pill-sm risk-${hailClass}`;
  $("outlookHailPill").textContent = hail.level === "aviso_oficial" ? "Aviso SMN" : hailClass;
  $("outlookHailValue").textContent = hail.label || "Condiciones bajas";
  const plainList = Array.isArray(hail.plain_reasons) ? hail.plain_reasons.slice(0, 2) : [];
  const plainExtra = plainList.length ? ` Por ${plainList.join(" y ")}.` : "";
  $("outlookHailNote").textContent = `${hail.summary || ""}${plainExtra}`;

  // Consenso X de 3 modelos (en lenguaje simple en el badge; detalle ECMWF/GFS/ICON solo en Modo Técnico)
  const cons = outlook.consensus || {};
  const badge = $("outlook6hConsensusBadge");
  if (cons.status === "ok" && cons.models_available > 0) {
    const convCount = cons.convective_agree_count ?? 0;
    const rainCount = cons.rain_agree_count ?? 0;
    const total = cons.models_available;
    if (convCount === total && rainCount === total) {
      badge.textContent = `Los ${total} pronósticos coinciden en tormenta y lluvia`;
    } else if (convCount >= 2 || rainCount >= 2) {
      badge.textContent = `${Math.max(convCount, rainCount)} de ${total} pronósticos ven tormenta o lluvia`;
    } else if (convCount === 0 && rainCount === 0) {
      badge.textContent = `Los ${total} pronósticos coinciden en tiempo calmo`;
    } else {
      badge.textContent = `Pronósticos divididos (${Math.max(convCount, rainCount)} de ${total} ven lluvia)`;
    }
    badge.className = `consensus-pill ${convCount >= 2 || rainCount >= 2 ? "is-active" : ""}`;
    const chips = (cons.models || [])
      .filter((m) => m.available)
      .map((m) => {
        const estado = m.sees_convective && m.sees_rain
          ? "tormenta/lluvia"
          : m.sees_convective
            ? "inestable"
            : m.sees_rain
              ? `${n(m.rain_6h_mm)} mm`
              : "calmo";
        return `<span class="model-chip"><strong>${m.label}</strong> ${estado}</span>`;
      })
      .join("");
    $("outlook6hModels").innerHTML = chips;
  } else {
    badge.textContent = "Consenso 3 modelos: sin verificar";
    badge.className = "consensus-pill is-unverified";
    $("outlook6hModels").innerHTML = `<span class="model-chip">Sin conexión en vivo a ECMWF/GFS/ICON</span>`;
  }

  // Perfil vertical en vivo (isoterma 0 °C + cizalladura 500 hPa)
  const vert = outlook.vertical || {};
  if (vert.status === "ok") {
    const parts = [];
    if (Number.isFinite(vert.isoterma_0c_agl_min_m)) {
      parts.push(`Isoterma 0 °C: <strong>${nInt(vert.isoterma_0c_agl_min_m)} m AGL</strong>`);
    }
    if (Number.isFinite(vert.cizalladura_10m_500hpa_max_ms)) {
      parts.push(`Cizalladura 10m–500 hPa: <strong>${n(vert.cizalladura_10m_500hpa_max_ms)} m/s</strong>`);
    }
    if (Number.isFinite(vert.gradiente_700_500_max_c_km)) {
      parts.push(`Gradiente 700–500: <strong>${n(vert.gradiente_700_500_max_c_km)} °C/km</strong>`);
    }
    $("outlook6hVertical").innerHTML = parts.join(" · ");
  } else {
    $("outlook6hVertical").textContent = "Perfil vertical en altura: sin verificar en esta consulta.";
  }

  $("outlook6hFootnote").textContent = hail.calibration_note || "";
}

function renderLiveEyes(liveEyes) {
  const bar = $("liveEyesBar");
  if (!bar) return;
  if (!liveEyes) {
    bar.hidden = true;
    return;
  }
  bar.hidden = false;
  const lt = liveEyes.lightning || {};
  const pill = $("liveEyesPill");
  if (lt.status === "ok") {
    const lvl = lt.level === "alto" ? "alto" : lt.level === "moderado" ? "moderado" : "bajo";
    pill.className = `pill-sm risk-${lvl}`;
    pill.textContent = lvl === "alto" ? "Rayos cerca" : lvl === "moderado" ? "Rayos en zona" : "Satélite en vivo";
    $("liveEyesHeadline").textContent = lt.headline || "Sin rayos cerca de Villa Mercedes";
    $("liveEyesSummary").textContent = lt.summary || "";
    const dt = parseUtc(lt.latest_scan_utc);
    $("liveEyesTime").textContent = dt ? `Satélite ${stampFmt.format(dt).slice(-5)} h` : "";
  } else {
    pill.className = "pill-sm risk-moderado";
    pill.textContent = "Sin verificar";
    $("liveEyesHeadline").textContent = "No pudimos consultar el satélite de rayos en vivo";
    $("liveEyesSummary").textContent = "Podés seguir el mapa y los avisos del SMN más abajo.";
    $("liveEyesTime").textContent = "";
  }
}

function classifyRisk(r, policy = currentPolicy) {
  const mlPct = primaryStormPct(r);
  const hi = Number.isFinite(policy?.ml_high_pct) ? policy.ml_high_pct : DEFAULT_POLICY.ml_high_pct;
  const mod = Number.isFinite(policy?.ml_moderate_pct) ? policy.ml_moderate_pct : DEFAULT_POLICY.ml_moderate_pct;
  const level =
    r.nivel_riesgo_tormenta === "alto" || (Number.isFinite(mlPct) && mlPct >= hi)
      ? "alto"
      : r.nivel_riesgo_tormenta === "moderado" || (Number.isFinite(mlPct) && mlPct >= mod)
        ? "moderado"
        : "bajo";
  const severeEvidence = Number.isFinite(r.codigo_tiempo_wmo) && r.codigo_tiempo_wmo >= 96;
  return { level, severeEvidence, hi, mod };
}

function renderDay() {
  const day = $("day").value;
  dayRows = allRows.filter((r) => r.day === day);
  if (!dayRows.length) return;

  const { day: todayStr, hour: nowHourStr } = currentLocalDayAndHour();
  const isToday = day === todayStr;

  const { totalMm: rainSum, coveredHours: rainHours } = computeDailyRain(day, allRows);
  const maxProb = peakBy(dayRows, "prob_precipitacion_pct");
  const maxGust = peakBy(dayRows, "rafaga_kmh");
  const maxCape = peakBy(dayRows, "cape_j_kg");
  const minDpres = minBy(dayRows, "delta_presion_1h");

  $("heroDate").textContent = (isToday ? "Hoy · " : "") + formatDayName(day);

  $("kpiRain").innerHTML = rainHours > 0 ? `${n(rainSum)} <small>mm</small>` : `— <small>mm</small>`;
  const rainCovNote = rainHours > 0 && rainHours < 24 ? ` · parcial (${rainHours}/24 h)` : "";
  $("kpiRainNote").textContent = maxProb
    ? `Prob. máx. ${nInt(maxProb.prob_precipitacion_pct)}% (${maxProb.hour})${rainCovNote}`
    : rainHours > 0
      ? `Cobertura ${rainHours}/24 h`
      : "Sin datos";

  $("kpiGust").innerHTML = `${n(maxGust?.rafaga_kmh)} <small>km/h</small>`;
  $("kpiGustNote").textContent = maxGust ? `Pico previsto a las ${maxGust.hour} h` : "Sin datos";

  $("kpiCape").innerHTML = `${nInt(maxCape?.cape_j_kg)} <small>J/kg</small>`;
  $("kpiCapeNote").textContent = maxCape ? `Máximo a las ${maxCape.hour} h` : "Sin datos";

  $("kpiPres").innerHTML = `${signed(minDpres?.delta_presion_1h)} <small>hPa</small>`;
  $("kpiPresNote").textContent = minDpres ? `Mayor caída en 1h a las ${minDpres.hour} h` : "Sin datos";

  // Pico de riesgo del día (usando la política única)
  const worstRow = dayRows.reduce((best, r) => {
    if (!best) return r;
    const pR = Number.isFinite(r.prob_tormenta_3h_pct) ? r.prob_tormenta_3h_pct : -1;
    const pB = Number.isFinite(best.prob_tormenta_3h_pct) ? best.prob_tormenta_3h_pct : -1;
    if (pR >= 0 && pB >= 0 && Math.abs(pR - pB) >= 1) return pR > pB ? r : best;
    const diff = RISK_ORDER[classifyRisk(r).level] - RISK_ORDER[classifyRisk(best).level];
    if (diff !== 0) return diff > 0 ? r : best;
    return (r.cape_j_kg || 0) > (best.cape_j_kg || 0) ? r : best;
  }, null);

  const highCount = dayRows.filter((r) => classifyRisk(r).level === "alto").length;
  const worstLevel = worstRow ? classifyRisk(worstRow).level : null;
  const mlPeakStr = Number.isFinite(worstRow?.prob_tormenta_3h_pct) ? ` · ${n(worstRow.prob_tormenta_3h_pct)}% Roca` : "";
  $("dayPeakText").textContent = worstRow
    ? `Riesgo ${worstLevel}${mlPeakStr} a las ${worstRow.hour} h${highCount > 1 ? ` (${highCount} h en alto)` : ""}`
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
      const effLevel = classifyRisk(r).level;
      btn.innerHTML = `
        <span class="hp-time">${isToday && r.hour === nowHourStr ? "Ahora" : r.hour.slice(0, 2) + "h"}</span>
        ${weatherSvg(r.codigo_tiempo_wmo, r.hour, 30)}
        <span class="hp-temp">${nInt(r.temperatura_c)}°</span>
        <span class="hp-prob">${probLabel}</span>
        <i class="dot dot-${effLevel}" title="Riesgo ${effLevel} de tormenta"></i>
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
      const effLevel = classifyRisk(r).level;
      [
        r.hour,
        `${n(r.temperatura_c)} °C (${signed(r.delta_temp_1h)})`,
        `${n(r.presion_nivel_mar_hpa)} hPa (${signed(r.delta_presion_1h)})`,
        `${nInt(r.humedad_relativa_pct)} %`,
        `${n(r.precipitacion_mm)} mm (${rainIntervalLabel(r.hour)})`,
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
      tdRisk.innerHTML = `<span class="pill-sm risk-${effLevel}">${effLevel}</span>`;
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
    <span>Lluvia (${rainIntervalLabel(r.hour)}) <b>${n(r.precipitacion_mm)} mm</b> (${nInt(r.prob_precipitacion_pct)}%)</span>
  `;

  $("stormHourTag").textContent = isNow ? `Ahora (${r.hour})` : `${r.hour} ART`;
  const badge = $("riskBadge");
  const mlPct = primaryStormPct(r);
  const { level: effectiveLevel, severeEvidence, hi, mod } = classifyRisk(r);
  badge.className = `risk-headline risk-${effectiveLevel}`;
  if (effectiveLevel === "alto") {
    badge.textContent = severeEvidence
      ? "Alerta: tormenta con señal severa / granizo"
      : "Probabilidad elevada de tormenta (próx. 3h)";
  } else if (effectiveLevel === "moderado") {
    badge.textContent = isNow ? "Atención: tiempo inestable" : "Atención: inestabilidad prevista";
  } else {
    badge.textContent = isNow ? "Riesgo bajo por ahora" : "Riesgo bajo para esta hora";
  }

  if (Number.isFinite(mlPct)) {
    $("mlProbBox").hidden = false;
    $("mlProbValue").textContent = `${n(mlPct)} %`;
    const bar = $("mlProbBar");
    bar.style.width = `${Math.max(2, Math.min(100, mlPct))}%`;
    bar.className = `ml-prob-bar ${mlPct >= hi ? "ml-alto" : mlPct >= mod ? "ml-moderado" : "ml-bajo"}`;
    $("mlProbPlain").textContent =
      mlPct >= hi
        ? "Roca estima probabilidad elevada de tormenta en las próximas 3 horas (no mide severidad por sí solo; revisá avisos oficiales del SMN)."
        : mlPct >= mod
          ? "Roca marca señales moderadas para las próximas 3 horas: no es seguro que llueva, pero conviene seguir la evolución."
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

function renderMapAndZones(smn, liveEyes = null) {
  const acpVerified = smn?.acp_status === "ok";
  const acpAll = acpVerified ? smn?.acp_recent || smn?.acp_villa_mercedes || [] : [];
  const showRecent = $("showRecentAcpToggle")?.checked;
  const showRadar = $("showRadarToggle")?.checked ?? true;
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
      const cls = !acpVerified
        ? "zone-unverified"
        : z.activeHits.length
          ? "zone-alto"
          : z.hits.length
            ? "zone-moderado"
            : "zone-bajo";
      const dotCls = !acpVerified
        ? "dot-unverified"
        : z.activeHits.length
          ? "dot-alto"
          : z.hits.length
            ? "dot-moderado"
            : "dot-bajo";
      btn.className = `zone-chip ${cls}`;
      const statusTxt = !acpVerified
        ? "No pudimos verificar avisos SMN"
        : z.activeHits.length
          ? `Punto dentro de ACP SMN N° ${z.activeHits[0].aviso_numero} (vigente)`
          : z.hits.length
            ? `Punto dentro de ACP N° ${z.hits[0].aviso_numero} (reciente)`
            : "Sin avisos activos verificados";
      btn.innerHTML = `
        <span class="zc-head"><i class="dot ${dotCls}"></i><strong>${z.short}</strong></span>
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

  if (!acpVerified) {
    $("mapFootnote").innerHTML = `No pudimos verificar los avisos oficiales del SMN para esta zona. Consultá directamente <a href="${SMN_ACP_URL}" target="_blank" rel="noopener">Avisos a Corto Plazo del SMN</a>.`;
  } else {
    $("mapFootnote").textContent = activeAcps.length
      ? `Hay ${activeAcps.length} aviso(s) oficial(es) SMN vigente(s). El polígono marca el área del aviso y cada marcador indica un punto de referencia, no trayectoria ni certeza barrial.`
      : showRecent && displayedAcps.length
        ? `Mostrando ${displayedAcps.length} aviso(s) SMN registrados recientemente en naranja punteado (referencia histórica). Sin avisos vigentes verificados en este momento.`
        : "Sin avisos oficiales a corto plazo (ACP) vigentes verificados para Villa Mercedes. Activá la casilla superior para ver avisos registrados recientemente.";
  }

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

  // Capa de radar de lluvia en vivo (RainViewer)
  if (radarTileLayer) {
    stormMap.removeLayer(radarTileLayer);
    radarTileLayer = null;
  }
  const radarInfo = liveEyes?.radar;
  if (showRadar && radarInfo?.status === "ok" && radarInfo.tile_url) {
    radarTileLayer = L.tileLayer(radarInfo.tile_url, {
      opacity: 0.55,
      maxNativeZoom: 7,
      maxZoom: 17,
      attribution: "Radar: RainViewer",
    }).addTo(stormMap);
  }

  // Rayos reales GOES-19 GLM (últimos 5 min, hasta 150 km)
  const lightningPts = liveEyes?.lightning?.status === "ok" ? liveEyes.lightning.points || [] : [];
  lightningPts.forEach((p) => {
    L.circleMarker([p.lat, p.lon], {
      radius: 5,
      color: "#b45309",
      weight: 1.5,
      fillColor: "#facc15",
      fillOpacity: 0.9,
    })
      .bindPopup(`<strong>Rayo detectado (satélite)</strong><br>A ${n(p.dist_km)} km de Villa Mercedes`)
      .addTo(mapLayerGroup);
  });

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
  const techFoot = $("outlook6hTechFoot");
  if (techFoot) techFoot.hidden = !isTech;
  if (isTech && dayRows.length) {
    requestAnimationFrame(() => drawDetailChart($("detailChart"), CHART_META[kind]));
  }
}

function renderSmn(smn) {
  const card = $("smnCard");
  const banner = $("acpBanner");
  const obs = smn?.latest_observation;
  const acpVerified = smn?.acp_status === "ok";
  const acps = acpVerified ? smn?.acp_villa_mercedes || [] : [];

  // Banner oficial: 3 estados (vigente / sin verificar / oculto si verificado sin activos)
  const activeAcp = acps.find(isAcpActive);
  if (!acpVerified) {
    banner.hidden = false;
    banner.className = "acp-banner acp-unverified";
    banner.innerHTML = `<strong>No pudimos verificar los avisos oficiales del SMN:</strong> consultá <a href="${SMN_ACP_URL}" target="_blank" rel="noopener">Avisos a Corto Plazo SMN</a> directamente.`;
  } else if (activeAcp) {
    banner.hidden = false;
    banner.className = "acp-banner";
    const dt = parseUtc(activeAcp.emitido_utc);
    banner.innerHTML = `<strong>Aviso a Corto Plazo SMN N° ${activeAcp.aviso_numero} (vigente · ${
      dt ? stampFmt.format(dt) + " ART" : activeAcp.emitido_local
    }):</strong> ${activeAcp.fenomeno || activeAcp.titulo}.`;
  } else {
    banner.hidden = true;
    banner.className = "acp-banner";
  }

  if (!obs && !acps.length && acpVerified) {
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
  } else if (smn?.obs_status === "unverified") {
    $("smnWeatherTitle").textContent = "No pudimos verificar la observación oficial SMN";
    $("smnTimeBadge").textContent = "Sin verificar";
    $("smnTimeBadge").className = "freshness-pill stale";
    $("smnStats").innerHTML = "";
  }
  if (!acpVerified) {
    $("smnAcpNote").textContent = "No pudimos verificar los avisos a muy corto plazo (ACP) del SMN.";
  } else if (acps.length) {
    const last = acps[0];
    const dt = parseUtc(last.emitido_utc);
    $("smnAcpNote").textContent = `Último ACP oficial SMN para Villa Mercedes: N° ${last.aviso_numero} (${
      dt ? stampFmt.format(dt) + " ART" : last.emitido_local
    }) — ${last.fenomeno || last.titulo}.`;
  } else {
    $("smnAcpNote").textContent = "Sin avisos a muy corto plazo (ACP) activos verificados para Villa Mercedes.";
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
    currentPolicy = { ...DEFAULT_POLICY, ...(data.policy || {}) };
    lastLoadedDay = todayStr;
    const captureDate = parseUtc(src.latest_capture_utc);
    const loadedDate = parseUtc(src.loaded_at_utc);
    updateFreshness(captureDate);
    renderOutlook6h(data.outlook_6h);
    renderLiveEyes(data.live_eyes);
    renderSmn(data.smn);
    renderMapAndZones(data.smn, data.live_eyes);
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
    if (lastPayload) renderMapAndZones(lastPayload.smn, lastPayload.live_eyes);
  });
  const radarToggle = $("showRadarToggle");
  if (radarToggle) {
    radarToggle.addEventListener("change", () => {
      if (lastPayload) renderMapAndZones(lastPayload.smn, lastPayload.live_eyes);
    });
  }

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

  const checkFreshnessOnResume = () => {
    if (document.visibilityState === "hidden" || !lastPayload) return;
    const expiresAt = parseUtc(lastPayload.source?.expires_at_utc);
    const { day: nowDay } = currentLocalDayAndHour();
    const expired = Boolean(expiresAt && Date.now() >= expiresAt.getTime());
    const dayChanged = Boolean(lastLoadedDay && nowDay !== lastLoadedDay);
    if (expired || dayChanged) {
      loadGold(false);
    } else {
      updateFreshness(parseUtc(lastPayload.source?.latest_capture_utc));
    }
  };
  document.addEventListener("visibilitychange", checkFreshnessOnResume);
  window.addEventListener("focus", checkFreshnessOnResume);
  window.addEventListener("online", () => loadGold(true));
}

bindEvents();
loadGold(false);
