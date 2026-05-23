from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from pathlib import Path
from typing import Optional
from datetime import datetime
import json, pandas as pd, numpy as np

# ── Rutas absolutas del proyecto ──────────────────────────────────────────────
RUTA_BASE    = Path(r"C:\proyecto_saberpro\saberpro_cauca")
RUTA_MODELS  = RUTA_BASE / "models"
RUTA_PARQUET = RUTA_BASE / "data" / "processed" / "cauca_limpio.parquet"

MEDIA_NACIONAL = 150.0
PUNTAJES = ["PUNT_RAZONAMIENTO","PUNT_LECTURA","PUNT_ESCRITURA",
             "PUNT_INGLES","PUNT_CIUDADANAS"]
NOMBRES  = ["Razonamiento","Lectura","Escritura","Ingles","Ciudadanas"]

# ── Cargar JSONs de NB04 y NB05 ───────────────────────────────────────────────
def _json(nombre):
    ruta = RUTA_MODELS / nombre
    if ruta.exists():
        with open(ruta, encoding="utf-8") as f:
            return json.load(f)
    return {}

stats   = _json("resultados_estadisticos.json")
informe = _json("informe_evaluacion.json")

# ── Calcular métricas EDA dinámicamente desde el Parquet ──────────────────────
EDA = {}
_est_avg, _hor_avg, _ies_avg = {}, {}, {}
try:
    df = pd.read_parquet(str(RUTA_PARQUET))
    for col in ["ESTRATO","HORAS_TRABAJO","ORIGEN_IES","ETAPA"]:
        if col in df.columns:
            df[col] = df[col].astype(str).str.strip().replace("nan", None)

    mc = round(float(df["PUNT_GLOBAL"].mean()), 2)
    brechas = {n: round(MEDIA_NACIONAL - float(df[p].mean()), 2)
               for p, n in zip(PUNTAJES, NOMBRES)}
    comp_max = max(brechas, key=brechas.get)
    comp_min = min(brechas, key=brechas.get)

    EDA = {
        "media_cauca":             mc,
        "media_nacional":          MEDIA_NACIONAL,
        "brecha_global":           round(MEDIA_NACIONAL - mc, 2),
        "pct_bajo_media":          round((df["PUNT_GLOBAL"] < MEDIA_NACIONAL).sum() /
                                        df["PUNT_GLOBAL"].notna().sum() * 100, 1),
        "brechas_competencias":   brechas,
        "competencia_mayor_brecha": comp_max,
        "brecha_mayor_pts":       brechas[comp_max],
        "competencia_menor_brecha": comp_min,
        "brecha_menor_pts":       brechas[comp_min],
        "total_registros":        len(df),
        "periodos":               sorted(df["PERIODO"].dropna().unique().tolist()),
        "municipios_analizados":  df["NOMBRE_MUNICIPIO"].nunique()
                                  if "NOMBRE_MUNICIPIO" in df.columns else 0,
    }

    _est_avg = (df.dropna(subset=["ESTRATO","PUNT_GLOBAL"])
                  .groupby("ESTRATO")["PUNT_GLOBAL"].mean().round(2).to_dict())
    _hor_avg = (df.dropna(subset=["HORAS_TRABAJO","PUNT_GLOBAL"])
                  .groupby("HORAS_TRABAJO")["PUNT_GLOBAL"].mean().round(2).to_dict())
    _ies_avg = (df.dropna(subset=["ORIGEN_IES","PUNT_GLOBAL"])
                  .groupby("ORIGEN_IES")["PUNT_GLOBAL"].mean().round(2).to_dict())
except Exception as e:
    print(f"[WARNING] Archivo de datos no cargado: {e}")

# ── Niveles educativos para scoring de perfil ──────────────────────────────────
_EDUC_SCORE = {
    "No sabe": 0, "Ninguno": 0, "Primaria incompleta": 1, "Primaria completa": 2,
    "Secundaria (Bachillerato) incompleta": 3,
    "Secundaria (Bachillerato) completa": 4,
    "Tecnica o tecnologica incompleta": 5,
    "Tecnica o tecnologica completa": 6,
    "Educacion profesional incompleta": 7,
    "Educacion profesional completa": 8,
    "Postgrado": 9,
}
_HORAS_SCORE = {
    "0 horas": 0, "01 a 10 horas": 1, "11 a 20 horas": 2,
    "21 a 30 horas": 3, "Mas de 30 horas": 4,
}
_ESTRATO_SCORE = {
    "Estrato 1": 1, "Estrato 2": 2, "Estrato 3": 3,
    "Estrato 4": 4, "Estrato 5": 5, "Estrato 6": 6,
}

# ── App FastAPI (AQUÍ ESTÁ LA VARIABLE 'app' QUE BUSCA UVICORN) ────────────────
app = FastAPI(
    title="API Saber Pro Cauca 2018-2022",
    description=(
        "API REST con resultados del analisis descriptivo e inferencial "
        "de brechas socioeconomicas en Saber Pro — Cauca 2018-2022. "
        "Unicomfacauca 2026."
    ),
    version="1.0.0",
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)

class PerfilEstudiante(BaseModel):
    estrato:              Optional[str] = "Estrato 2"
    horas_trabajo_semanal: Optional[str] = "0 horas"
    educacion_padre:      Optional[str] = "Secundaria (Bachillerato) completa"
    educacion_madre:      Optional[str] = "Secundaria (Bachillerato) completa"
    tipo_ies:             Optional[str] = "Oficial"

# ── Endpoints ─────────────────────────────────────────────────────────────────
@app.get("/", tags=["Info"])
def raiz():
    return {
        "proyecto":    "Analitica de Brechas Socioeconomicas Saber Pro Cauca 2018-2022",
        "autoras":     ["Claudia E. Mejia Cuasquer", "Yaseni Silva Bolanos"],
        "institucion": "Corporacion Universitaria Comfacauca — Unicomfacauca",
        "metodologia": "CRISP-DM",
        "version":     "1.0.0",
        "docs":        "/docs",
    }

@app.get("/health", tags=["Info"])
def health():
    return {
        "status":    "ok",
        "timestamp": datetime.now().isoformat(),
        "datos_cargados": {
            "datos_maestros": bool(EDA),
            "stats":     bool(stats),
            "informe":   bool(informe),
        },
    }

@app.get("/brecha_global", tags=["Analisis"])
def brecha_global():
    return {
        "media_cauca":       EDA.get("media_cauca"),
        "media_nacional":    MEDIA_NACIONAL,
        "brecha_puntos":     EDA.get("brecha_global"),
        "pct_bajo_media":    EDA.get("pct_bajo_media"),
        "total_registros":   EDA.get("total_registros"),
        "periodo":           "2018-2022",
        "periodos":          EDA.get("periodos", []),
    }

@app.get("/brechas_competencias", tags=["Analisis"])
def brechas_competencias():
    return {
        "brechas":                   EDA.get("brechas_competencias", {}),
        "competencia_mayor_brecha":  EDA.get("competencia_mayor_brecha"),
        "brecha_mayor_pts":          EDA.get("brecha_mayor_pts"),
        "competencia_menor_brecha":  EDA.get("competencia_menor_brecha"),
        "brecha_menor_pts":          EDA.get("brecha_menor_pts"),
        "referencia":                f"Media nacional = {MEDIA_NACIONAL} pts",
    }

@app.get("/pruebas_estadisticas", tags=["Inferencia"])
def pruebas_estadisticas():
    pruebas = stats.get("pruebas", [])
    n_sig   = sum(1 for p in pruebas if p.get("Significativa", False))
    return {
        "total_pruebas":  len(pruebas),
        "significativas": n_sig,
        "alpha":          stats.get("alpha", 0.05),
        "normalidad":     stats.get("normalidad", {}),
        "pruebas":        pruebas,
    }

@app.get("/correlaciones_spearman", tags=["Inferencia"])
def correlaciones_spearman():
    sp  = stats.get("spearman_global", [])
    sig = [r for r in sp if r.get("Sig.", "ns") != "ns"]
    return {
        "total":         len(sp),
        "significativas": len(sig),
        "correlaciones": sp,
    }

@app.post("/perfil_estudiante", tags=["Evaluacion"])
def perfil_estudiante(perfil: PerfilEstudiante):
    datos    = perfil.model_dump()   
    riesgos, protectores = [], []
    media_ref = EDA.get("media_cauca", 144.0)

    est_score = _ESTRATO_SCORE.get(datos['estrato'], 2)
    media_est = _est_avg.get(datos['estrato'], media_ref)
    if est_score <= 2:
        riesgos.append(
            f"{datos['estrato']}: promedio historico {media_est:.1f} pts — "
            f"brecha de {MEDIA_NACIONAL - media_est:.1f} pts vs media nacional"
        )
    else:
        protectores.append(
            f"{datos['estrato']}: promedio historico {media_est:.1f} pts"
        )

    h_score = _HORAS_SCORE.get(datos['horas_trabajo_semanal'], 0)
    if h_score >= 3:
        riesgos.append(
            f"Jornada laboral alta ({datos['horas_trabajo_semanal']}): "
            "penaliza el rendimiento academico (K-W p<0.05)"
        )
    elif h_score == 0:
        protectores.append(
            "Sin carga laboral: mayor disponibilidad para el estudio"
        )

    educ_p = _EDUC_SCORE.get(datos['educacion_padre'], 4)
    educ_m = _EDUC_SCORE.get(datos['educacion_madre'], 4)
    educ_prom = (educ_p + educ_m) / 2
    if educ_prom >= 7:
        protectores.append(
            "Capital educativo familiar alto: factor protector del rendimiento (Spearman p<0.05)"
        )
    elif educ_prom <= 2:
        riesgos.append(
            "Capital educativo familiar bajo: correlacion negativa con el puntaje (Spearman p<0.05)"
        )

    media_ies = _ies_avg.get(datos['tipo_ies'], media_ref)
    if media_ies < media_ref:
        riesgos.append(
            f"IES {datos['tipo_ies']}: promedio historico {media_ies:.1f} pts "
            f"— {media_ref - media_ies:.1f} pts bajo la media departamental"
        )
    else:
        protectores.append(
            f"IES {datos['tipo_ies']}: promedio historico {media_ies:.1f} pts"
        )

    n_r   = len(riesgos)
    nivel = "ALTO" if n_r >= 3 else "MODERADO" if n_r >= 1 else "BAJO"

    return {
        "perfil_recibido":        datos,
        "nivel_riesgo_academico": nivel,
        "factores_de_riesgo":     riesgos,
        "factores_protectores":   protectores,
        "media_cauca_ref":        media_ref,
        "media_nacional_ref":     MEDIA_NACIONAL,
        "nota": (
            "Evaluacion basada en patrones estadisticos historicos Cauca 2018-2022. "
            "No es un predictor individual sino un indicator estructural."
        ),
    }