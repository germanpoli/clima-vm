"""Núcleo puro de Entrega 20: ROCA Granizo por área separando los 4 productos de Astra §18.1."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

import numpy as np

MIN_POSITIVOS_CALIBRACION_GRANIZO = 30

# Umbrales físicos basados en literatura convectiva (NOAA NSSL / perfiles locales Entrega 16)
CAPE_MOD_J_KG = 500.0
CAPE_ALTO_J_KG = 1200.0
SHEAR_MOD_MS = 15.0
SHEAR_ALTO_MS = 22.0
LAPSE_MOD_C_KM = 6.5
LAPSE_ALTO_C_KM = 7.2
FREEZING_OPT_MIN_M = 2200.0
FREEZING_OPT_MAX_M = 4300.0
FREEZING_MELT_HIGH_M = 4600.0


def _as_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


@dataclass(frozen=True)
class HailEnvironmentAssessment:
    """Producto 1 (§18.1): ambiente físico favorable para granizo."""

    nivel: str  # "bajo", "moderado", "alto", "sin_datos"
    indice_fisico: float | None  # 0.0..1.0 (índice físico, NO probabilidad calibrada)
    es_probabilidad_calibrada: bool
    motivo: str


def classify_hail_environment(
    *,
    cape_j_kg: float | None,
    cizalladura_10m_500hpa_ms: float | None,
    gradiente_700_500_c_km: float | None,
    isoterma_0c_agl_m: float | None,
) -> HailEnvironmentAssessment:
    """Evalúa el Producto 1 (ambiente favorable) sin inventar una probabilidad calibrada."""
    cape = _as_float(cape_j_kg)
    shear = _as_float(cizalladura_10m_500hpa_ms)
    lapse = _as_float(gradiente_700_500_c_km)
    freezing = _as_float(isoterma_0c_agl_m)

    if cape is None or shear is None:
        return HailEnvironmentAssessment(
            nivel="sin_datos",
            indice_fisico=None,
            es_probabilidad_calibrada=False,
            motivo="Faltan CAPE o cizalladura profunda (10m–500 hPa) para evaluar ambiente.",
        )

    # Normalización acotada de cada ingrediente físico en [0, 1]
    s_cape = min(max(cape / 2000.0, 0.0), 1.0)
    s_shear = min(max((shear - 8.0) / 22.0, 0.0), 1.0)
    s_lapse = min(max(((lapse if lapse is not None else 6.0) - 5.5) / 2.5, 0.0), 1.0)

    # Nivel de congelación: ventana óptima ~2.2–4.3 km AGL; sobre 4.6 km derrite más piedra chica
    if freezing is None:
        s_freeze = 0.5
    elif freezing <= 0.0:
        s_freeze = 0.2
    elif FREEZING_OPT_MIN_M <= freezing <= FREEZING_OPT_MAX_M:
        s_freeze = 1.0
    elif freezing > FREEZING_MELT_HIGH_M:
        s_freeze = 0.35
    else:
        s_freeze = 0.7

    # Sin energía convectiva (CAPE muy bajo), la cizalladura sola no forma granizo
    if cape < 150.0:
        score = round(0.15 * s_cape, 4)
        return HailEnvironmentAssessment(
            nivel="bajo",
            indice_fisico=score,
            es_probabilidad_calibrada=False,
            motivo=f"CAPE bajo ({cape:.0f} J/kg): sin inestabilidad convectiva suficiente.",
        )

    raw_index = 0.40 * s_cape + 0.35 * s_shear + 0.15 * s_lapse + 0.10 * s_freeze
    index = round(min(max(raw_index, 0.0), 1.0), 4)

    # Regla física transparente por ingredientes
    if cape >= CAPE_ALTO_J_KG and shear >= SHEAR_ALTO_MS and (lapse is None or lapse >= LAPSE_MOD_C_KM):
        nivel = "alto"
        motivo = (
            f"Ambiente muy favorable: CAPE {cape:.0f} J/kg, cizalladura {shear:.1f} m/s"
            + (f", gradiente {lapse:.1f} °C/km" if lapse is not None else "")
            + (f", isoterma 0 °C {freezing:.0f} m AGL" if freezing is not None else "")
            + "."
        )
    elif (cape >= CAPE_MOD_J_KG and shear >= SHEAR_MOD_MS) or (cape >= CAPE_ALTO_J_KG and shear >= 12.0):
        nivel = "moderado"
        motivo = (
            f"Ambiente moderado: CAPE {cape:.0f} J/kg, cizalladura {shear:.1f} m/s"
            + (f", isoterma 0 °C {freezing:.0f} m AGL" if freezing is not None else "")
            + "."
        )
    else:
        nivel = "bajo"
        motivo = f"Ambiente débil para granizo: CAPE {cape:.0f} J/kg, cizalladura {shear:.1f} m/s."

    return HailEnvironmentAssessment(
        nivel=nivel,
        indice_fisico=index,
        es_probabilidad_calibrada=False,
        motivo=motivo,
    )


@dataclass(frozen=True)
class ConvectiveDetectionAssessment:
    """Producto 2 (§18.1): señales recientes de evolución convectiva (GLM / ABI / radar)."""

    estado: str  # "sin_cobertura", "sin_senal", "senal_convectiva", "senal_intensa"
    fuentes_disponibles: tuple[str, ...]
    edad_max_min: float | None
    detalle: str


def classify_convective_detection(
    *,
    glm_cobertura_ok: bool | None = None,
    glm_destellos_25km: int | None = None,
    glm_destellos_100km: int | None = None,
    abi_cobertura_ok: bool | None = None,
    abi_tb_min_c: float | None = None,
    abi_enfriamiento_c: float | None = None,
    radar_cobertura_ok: bool | None = None,
    radar_max_dbz: float | None = None,
    edad_max_min: float | None = None,
) -> ConvectiveDetectionAssessment:
    """Evalúa el Producto 2 respetando T36: ausencia de cobertura != cero actividad."""
    fuentes: list[str] = []
    signals: list[str] = []
    intensa = False
    convectiva = False

    if glm_cobertura_ok is True:
        fuentes.append("GOES-19 GLM")
        d25 = int(glm_destellos_25km or 0)
        d100 = int(glm_destellos_100km or 0)
        if d25 >= 15 or d100 >= 40:
            intensa = True
            signals.append(f"GLM activo ({d25} destellos en 0–25 km, {d100} en 0–100 km)")
        elif d25 >= 1 or d100 >= 5:
            convectiva = True
            signals.append(f"GLM moderado ({d25} en 0–25 km, {d100} en 0–100 km)")

    if abi_cobertura_ok is True:
        fuentes.append("GOES-19 ABI C13")
        tb = _as_float(abi_tb_min_c)
        dt_tb = _as_float(abi_enfriamiento_c)
        if tb is not None and tb <= -55.0:
            intensa = True
            signals.append(f"Tope frío ABI {tb:.1f} °C")
        elif tb is not None and tb <= -40.0:
            convectiva = True
            signals.append(f"Tope convectivo ABI {tb:.1f} °C")
        if dt_tb is not None and dt_tb <= -5.0:
            convectiva = True
            signals.append(f"enfriamiento {dt_tb:.1f} °C")

    if radar_cobertura_ok is True:
        fuentes.append("Radar RMA16/Tiles")
        dbz = _as_float(radar_max_dbz)
        if dbz is not None and dbz >= 55.0:
            intensa = True
            signals.append(f"eco intenso {dbz:.0f} dBZ")
        elif dbz is not None and dbz >= 40.0:
            convectiva = True
            signals.append(f"eco convectivo {dbz:.0f} dBZ")

    if not fuentes:
        return ConvectiveDetectionAssessment(
            estado="sin_cobertura",
            fuentes_disponibles=(),
            edad_max_min=_as_float(edad_max_min),
            detalle="Sin cobertura válida de GLM, ABI ni radar en la ventana (T36: distinto de cero actividad).",
        )

    if intensa:
        estado = "senal_intensa"
    elif convectiva:
        estado = "senal_convectiva"
    else:
        estado = "sin_senal"

    detalle = "; ".join(signals) if signals else f"Sin señales convectivas relevantes en {', '.join(fuentes)}."
    return ConvectiveDetectionAssessment(
        estado=estado,
        fuentes_disponibles=tuple(fuentes),
        edad_max_min=_as_float(edad_max_min),
        detalle=detalle,
    )


@dataclass(frozen=True)
class OfficialWarningAssessment:
    """Producto 3 (§18.1): aviso oficial SMN separado de ROCA."""

    tiene_aviso_oficial: bool
    menciona_granizo: bool
    fuente: str
    detalle: str


def classify_official_warning(
    *,
    acp_vigente: bool,
    acp_menciona_granizo: bool,
    acp_id: str | None = None,
    acp_texto: str | None = None,
) -> OfficialWarningAssessment:
    """Separa el aviso oficial del SMN sin atribuirlo a ROCA."""
    if not acp_vigente:
        return OfficialWarningAssessment(
            tiene_aviso_oficial=False,
            menciona_granizo=False,
            fuente="SMN ACP",
            detalle="Sin aviso oficial a muy corto plazo vigente en el área.",
        )
    prefix = f"ACP {acp_id}" if acp_id else "ACP SMN vigente"
    suffix = " con mención de granizo" if acp_menciona_granizo else " sin mención explícita de granizo"
    text_part = f": {acp_texto}" if acp_texto else ""
    return OfficialWarningAssessment(
        tiene_aviso_oficial=True,
        menciona_granizo=bool(acp_menciona_granizo),
        fuente="SMN ACP",
        detalle=f"{prefix}{suffix}{text_part}",
    )


@dataclass(frozen=True)
class SurfaceHailAssessment:
    """Producto 4 (§18.1): observación verificable de granizo en superficie."""

    estado: str
    # "confirmado_instrumental", "corroborado_documental",
    # "negativo_verificable_estacion", "solo_danos_sin_piedra", "desconocido"
    es_verificable_negativo: bool
    detalle: str


def classify_surface_hail(
    *,
    saor_obs_disponible: bool,
    saor_granizo_gr: bool,
    hemeroteca_granizo_confirmado: bool = False,
    hemeroteca_solo_danos: bool = False,
) -> SurfaceHailAssessment:
    """Evalúa Producto 4: nunca infiere granizo desde lluvia, radar o rayos."""
    if saor_granizo_gr:
        return SurfaceHailAssessment(
            estado="confirmado_instrumental",
            es_verificable_negativo=True,
            detalle="Granizo reportado instrumentalmente en estación SAOR (METAR/SPECI código GR).",
        )
    if hemeroteca_granizo_confirmado:
        return SurfaceHailAssessment(
            estado="corroborado_documental",
            es_verificable_negativo=bool(saor_obs_disponible),
            detalle="Granizo reportado en superficie por fuente documental independiente (hemeroteca).",
        )
    if hemeroteca_solo_danos:
        return SurfaceHailAssessment(
            estado="solo_danos_sin_piedra",
            es_verificable_negativo=bool(saor_obs_disponible),
            detalle="Se reportaron daños por temporal pero sin confirmación verificable de caída de piedra.",
        )
    if saor_obs_disponible:
        return SurfaceHailAssessment(
            estado="negativo_verificable_estacion",
            es_verificable_negativo=True,
            detalle="Estación SAOR observó sin granizo (negativo verificable puntual en Villa Reynolds).",
        )
    return SurfaceHailAssessment(
        estado="desconocido",
        es_verificable_negativo=False,
        detalle="Sin observación en superficie disponible (silencio = desconocido, nunca negativo).",
    )


def evaluate_hail_environment_vs_saor(
    rows: list[dict[str, Any]],
    *,
    negativos_barriales_verificables: bool = False,
    min_positivos_calibracion: int = MIN_POSITIVOS_CALIBRACION_GRANIZO,
) -> dict[str, Any]:
    """Evalúa el Producto 1 (ambiente físico) solo contra observaciones independientes SAOR.

    Cada fila de `rows` debe incluir:
      - `nivel_ambiente`: "bajo" | "moderado" | "alto" | "sin_datos"
      - `saor_obs_disponible`: bool
      - `saor_granizo_gr`: bool
      - `saor_tormenta`: bool (opcional)
      - `cape_j_kg`, `cizalladura_10m_500hpa_ms`, `gradiente_700_500_c_km`, `isoterma_0c_agl_m` (opcionales)
    """
    n_total = len(rows)
    verificables = [r for r in rows if bool(r.get("saor_obs_disponible"))]
    desconocidos = n_total - len(verificables)

    positivos = [r for r in verificables if bool(r.get("saor_granizo_gr"))]
    negativos = [r for r in verificables if not bool(r.get("saor_granizo_gr"))]

    by_level: dict[str, dict[str, Any]] = {}
    for level in ("bajo", "moderado", "alto", "sin_datos"):
        subset = [r for r in verificables if r.get("nivel_ambiente") == level]
        pos = sum(1 for r in subset if bool(r.get("saor_granizo_gr")))
        neg = len(subset) - pos
        by_level[level] = {
            "n_verificables": len(subset),
            "n_positivos_gr": pos,
            "n_negativos_saor": neg,
            "tasa_granizo_pct": round(100.0 * pos / len(subset), 3) if subset else None,
            "recall_pct": round(100.0 * pos / len(positivos), 2) if positivos else None,
        }

    # Regla de alerta "moderado o alto"
    alerted = [r for r in verificables if r.get("nivel_ambiente") in ("moderado", "alto")]
    tp = sum(1 for r in alerted if bool(r.get("saor_granizo_gr")))
    fp = len(alerted) - tp
    fn = len(positivos) - tp

    # Medianas físicas por clase observada en SAOR
    def _group_medians(subset: list[dict[str, Any]]) -> dict[str, float | None]:
        out: dict[str, float | None] = {"n": len(subset)}
        for key in (
            "cape_j_kg",
            "cizalladura_10m_500hpa_ms",
            "gradiente_700_500_c_km",
            "isoterma_0c_agl_m",
        ):
            vals = [v for r in subset if (v := _as_float(r.get(key))) is not None]
            out[f"mediana_{key}"] = round(float(np.median(vals)), 2) if vals else None
        return out

    sin_ts = [r for r in verificables if not bool(r.get("saor_tormenta")) and not bool(r.get("saor_granizo_gr"))]
    ts_sin_gr = [r for r in verificables if bool(r.get("saor_tormenta")) and not bool(r.get("saor_granizo_gr"))]

    n_pos = len(positivos)
    apto_calibrar_estacion = n_pos >= min_positivos_calibracion
    apto_publicar_barrial = bool(apto_calibrar_estacion and negativos_barriales_verificables)

    if not apto_calibrar_estacion:
        motivo_calibracion = (
            f"Muestra insuficiente para calibrar porcentaje de granizo: solo {n_pos} horas con GR "
            f"confirmado en SAOR (mínimo requerido: {min_positivos_calibracion}) y sin red barrial de "
            "negativos verificables. Mantener los 4 productos separados sin publicar % de granizo."
        )
    elif not negativos_barriales_verificables:
        motivo_calibracion = (
            "Apto solo a nivel puntual de estación SAOR; faltan negativos verificables por barrio "
            "para calibrar probabilidad barrial."
        )
    else:
        motivo_calibracion = "Muestra y cobertura de negativos suficientes para calibrar probabilidad."

    return {
        "n_horas_totales": n_total,
        "n_horas_verificables_saor": len(verificables),
        "n_horas_desconocidas": desconocidos,
        "cobertura_verificacion_pct": round(100.0 * len(verificables) / n_total, 2) if n_total else 0.0,
        "n_positivos_gr_saor": n_pos,
        "n_negativos_saor": len(negativos),
        "por_nivel_ambiente": by_level,
        "alerta_moderado_o_alto": {
            "n_horas_alerta": len(alerted),
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "recall_pct": round(100.0 * tp / n_pos, 2) if n_pos else None,
            "far_pct": round(100.0 * fp / len(alerted), 2) if alerted else None,
        },
        "perfiles_por_clase_saor": {
            "sin_tormenta": _group_medians(sin_ts),
            "ts_sin_granizo": _group_medians(ts_sin_gr),
            "granizo_saor": _group_medians(positivos),
        },
        "apto_calibrar_probabilidad_estacion": apto_calibrar_estacion,
        "apto_publicar_probabilidad_barrial": apto_publicar_barrial,
        "motivo_calibracion": motivo_calibracion,
    }
