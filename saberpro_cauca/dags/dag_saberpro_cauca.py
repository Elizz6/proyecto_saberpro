"""
DAG: dag_saberpro_cauca
Orquestación del pipeline de analítica Saber Pro — Cauca 2018-2022
CRISP-DM Fases 3-6 | Unicomfacauca 2026
"""

from datetime import datetime, timedelta
from pathlib import Path
import json

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# ─── RUTAS DEL PROYECTO (deben coincidir con RUTA_BASE de los notebooks) ──────
RUTA_BASE      = Path("/opt/airflow/project")
RUTA_PROCESSED = RUTA_BASE / "data" / "processed"
RUTA_MODELS    = RUTA_BASE / "models"
RUTA_FIGURES   = RUTA_BASE / "reports" / "figures"
RUTA_CSV       = RUTA_PROCESSED / "cauca_limpio.csv"

# ─── ARGUMENTOS POR DEFECTO ───────────────────────────────────────────────────
default_args = {
    "owner":            "unicomfacauca",
    "depends_on_past":  False,
    "start_date":       datetime(2026, 1, 1),
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=3),
}


# ══════════════════════════════════════════════════════════════════════════════
# FUNCIONES DE CADA TAREA
# ══════════════════════════════════════════════════════════════════════════════

def verificar_datos(**context):
    """
    TAREA 1 — Verifica que el dataset limpio generado por NB02 exista.
    Si no existe, lanza un error claro antes de continuar el pipeline.
    """
    import os

    print("=" * 60)
    print("  TAREA 1 — Verificación de datos de entrada")
    print("=" * 60)

    archivos_requeridos = {
        "Dataset limpio (Capa Plata)": RUTA_CSV,
        "Resultados estadísticos":     RUTA_MODELS / "resultados_estadisticos.json",
        "Informe de evaluación":       RUTA_MODELS / "informe_evaluacion.json",
    }

    errores = []
    for nombre, ruta in archivos_requeridos.items():
        if ruta.exists():
            size_mb = ruta.stat().st_size / (1024 * 1024)
            print(f"  OK  {nombre}: {ruta.name} ({size_mb:.1f} MB)")
        else:
            print(f"  !!  {nombre}: NO ENCONTRADO en {ruta}")
            errores.append(nombre)

    if errores:
        raise FileNotFoundError(
            f"Archivos faltantes: {errores}. "
            "Ejecute NB02 → NB04 → NB05 antes de correr el DAG."
        )

    print("\n  Todos los archivos de entrada verificados correctamente.")
    return {"status": "ok", "csv": str(RUTA_CSV)}


def calcular_metricas_eda(**context):
    """
    TAREA 2 — Calcula métricas EDA clave desde el CSV limpio.
    Equivalente al análisis descriptivo de NB03.
    """
    import pandas as pd
    import numpy as np

    print("=" * 60)
    print("  TAREA 2 — Cálculo de métricas EDA")
    print("=" * 60)

    MEDIA_NACIONAL = 150.0
    PUNTAJES  = ["PUNT_RAZONAMIENTO", "PUNT_LECTURA", "PUNT_ESCRITURA",
                  "PUNT_INGLES", "PUNT_CIUDADANAS"]
    NOMBRES   = ["Razonamiento", "Lectura", "Escritura", "Ingles", "Ciudadanas"]

    df = pd.read_csv(str(RUTA_CSV), encoding="utf-8-sig")
    for col in ["ESTRATO", "HORAS_TRABAJO", "ORIGEN_IES", "ETAPA"]:
        if col in df.columns:
            df[col] = df[col].astype(str).str.strip().replace("nan", np.nan)

    media_cauca = round(float(df["PUNT_GLOBAL"].mean()), 2)
    brechas = {
        n: round(MEDIA_NACIONAL - float(df[p].mean()), 2)
        for p, n in zip(PUNTAJES, NOMBRES)
    }

    metricas = {
        "media_cauca":         media_cauca,
        "media_nacional":      MEDIA_NACIONAL,
        "brecha_global":       round(MEDIA_NACIONAL - media_cauca, 2),
        "pct_bajo_media":      round(
            (df["PUNT_GLOBAL"] < MEDIA_NACIONAL).sum()
            / df["PUNT_GLOBAL"].notna().sum() * 100, 1
        ),
        "total_registros":     len(df),
        "brechas_competencias": brechas,
        "comp_max_brecha":     max(brechas, key=brechas.get),
        "comp_min_brecha":     min(brechas, key=brechas.get),
        "n_municipios":        df["NOMBRE_MUNICIPIO"].nunique()
                               if "NOMBRE_MUNICIPIO" in df.columns else 0,
        "periodo_critico":     int(
            df.groupby("PERIODO")["PUNT_GLOBAL"].mean().idxmin()
        ),
        "timestamp":           datetime.now().isoformat(),
    }

    # Guardar para que las tareas siguientes lo usen
    ruta_eda = RUTA_MODELS / "dag_metricas_eda.json"
    with open(str(ruta_eda), "w", encoding="utf-8") as f:
        json.dump(metricas, f, ensure_ascii=False, indent=2)

    print(f"\n  Registros:      {metricas['total_registros']:,}")
    print(f"  Media Cauca:    {metricas['media_cauca']} pts")
    print(f"  Brecha global:  {metricas['brecha_global']} pts")
    print(f"  Mayor brecha:   {metricas['comp_max_brecha']} "
          f"({brechas[metricas['comp_max_brecha']]} pts)")
    print(f"  Guardado en:    {ruta_eda.name}")
    return metricas


def evaluar_pruebas_estadisticas(**context):
    """
    TAREA 3 — Lee los resultados de NB04 y valida los criterios de éxito
    estadísticos del proyecto (OE2 exige >= 3 variables significativas).
    """
    print("=" * 60)
    print("  TAREA 3 — Evaluación de pruebas estadísticas")
    print("=" * 60)

    ALPHA = 0.05
    ruta_stats = RUTA_MODELS / "resultados_estadisticos.json"
    with open(str(ruta_stats), encoding="utf-8") as f:
        stats = json.load(f)

    pruebas    = stats.get("pruebas", [])
    sp_global  = stats.get("spearman_global", [])
    n_total    = len(pruebas)
    n_sig      = sum(1 for p in pruebas if p.get("Significativa", False))
    n_sp_sig   = sum(1 for c in sp_global if c.get("Sig.", "ns") != "ns")

    print(f"\n  Pruebas totales:          {n_total}")
    print(f"  Significativas (p<{ALPHA}): {n_sig}")
    print(f"  Criterio S2 (>= 3):       {'OK' if n_sig >= 3 else 'NO CUMPLIDO'}")
    print(f"  Correlaciones Spearman:   {len(sp_global)}")
    print(f"  Correlaciones sig.:       {n_sp_sig}")

    print(f"\n  {'Variable':<28} {'Prueba':<14} {'p-value':<12} {'eta2':<8} Sig.")
    print("  " + "-" * 68)
    for p in pruebas:
        sig = "SI" if p.get("Significativa", False) else "NO"
        print(f"  {p.get('Variable',''):<28} "
              f"{p.get('Prueba',''):<14} "
              f"{str(p.get('p_value','')):<12} "
              f"{str(p.get('eta2','')):<8} {sig}")

    if n_sig < 3:
        raise ValueError(
            f"Criterio S2 no cumplido: solo {n_sig} variables significativas "
            f"(se requieren >= 3). Revise NB04."
        )

    resultado = {
        "n_pruebas":           n_total,
        "n_significativas":    n_sig,
        "n_spearman_sig":      n_sp_sig,
        "criterio_s2_cumplido": n_sig >= 3,
        "alpha":               ALPHA,
        "timestamp":           datetime.now().isoformat(),
    }
    ruta_out = RUTA_MODELS / "dag_evaluacion_estadistica.json"
    with open(str(ruta_out), "w", encoding="utf-8") as f:
        json.dump(resultado, f, ensure_ascii=False, indent=2)

    print(f"\n  Resultado guardado: {ruta_out.name}")
    return resultado


def generar_reporte_dag(**context):
    """
    TAREA 4 — Consolida todos los resultados y genera el reporte final del DAG.
    Equivalente a la síntesis de NB05.
    """
    print("=" * 60)
    print("  TAREA 4 — Generación del reporte consolidado")
    print("=" * 60)

    # Leer métricas de tareas anteriores
    eda_path  = RUTA_MODELS / "dag_metricas_eda.json"
    stat_path = RUTA_MODELS / "dag_evaluacion_estadistica.json"
    inf_path  = RUTA_MODELS / "informe_evaluacion.json"

    eda   = json.load(open(str(eda_path),  encoding="utf-8")) if eda_path.exists()  else {}
    estad = json.load(open(str(stat_path), encoding="utf-8")) if stat_path.exists() else {}
    inf   = json.load(open(str(inf_path),  encoding="utf-8")) if inf_path.exists()  else {}

    cumplimiento = inf.get("cumplimiento", {})

    reporte = {
        "dag":              "dag_saberpro_cauca",
        "ejecucion":        datetime.now().isoformat(),
        "proyecto":         "Analítica Brechas Saber Pro Cauca 2018-2022",
        "institucion":      "Unicomfacauca",
        "metricas_eda":     eda,
        "evaluacion_stat":  estad,
        "cumplimiento":     cumplimiento,
        "estado_pipeline":  "EXITOSO",
    }

    ruta_reporte = RUTA_MODELS / "dag_reporte_final.json"
    with open(str(ruta_reporte), "w", encoding="utf-8") as f:
        json.dump(reporte, f, ensure_ascii=False, indent=2)

    print(f"\n  Media Cauca:           {eda.get('media_cauca', 'N/A')} pts")
    print(f"  Brecha global:         {eda.get('brecha_global', 'N/A')} pts")
    print(f"  Pruebas significativas:{estad.get('n_significativas', 'N/A')}")
    print(f"  Criterio S2:           {'OK' if estad.get('criterio_s2_cumplido') else 'NO'}")
    print(f"  Cumplimiento:          {cumplimiento}")
    print(f"\n  Reporte guardado: {ruta_reporte.name}")
    return {"status": "EXITOSO", "reporte": str(ruta_reporte)}


def verificar_api(**context):
    """
    TAREA 5 — Verifica que la API FastAPI (NB06) esté respondiendo.
    Si no está activa, lo reporta como advertencia (no falla el DAG).
    """
    import urllib.request

    print("=" * 60)
    print("  TAREA 5 — Verificación de API FastAPI")
    print("=" * 60)

    try:
        resp = urllib.request.urlopen("http://127.0.0.1:8000/health", timeout=5)
        data = json.loads(resp.read().decode())
        print(f"  API activa:    {data.get('status')}")
        print(f"  Datos:         {data.get('datos_cargados')}")
        print(f"  Timestamp:     {data.get('timestamp')}")
        return {"api_activa": True, "respuesta": data}
    except Exception as e:
        print(f"  AVISO: API no disponible ({e})")
        print("  Esto no detiene el DAG — la API corre de forma independiente.")
        return {"api_activa": False, "error": str(e)}


# ══════════════════════════════════════════════════════════════════════════════
# DEFINICIÓN DEL DAG
# ══════════════════════════════════════════════════════════════════════════════

with DAG(
    dag_id="dag_saberpro_cauca",
    description="Pipeline de analítica Saber Pro Cauca 2018-2022 — Unicomfacauca",
    default_args=default_args,
    schedule="0 6 * * 1",   # Cada lunes a las 6:00 AM
    catchup=False,
    tags=["saberpro", "cauca", "unicomfacauca", "crisp-dm"],
) as dag:

    # ── TAREA 1: Verificar archivos de entrada ────────────────────────────────
    t1_verificar = PythonOperator(
        task_id="t1_verificar_datos",
        python_callable=verificar_datos,
        doc_md="Verifica que cauca_limpio.csv y los JSONs de NB04/NB05 existan.",
    )

    # ── TAREA 2: Calcular métricas EDA ───────────────────────────────────────
    t2_eda = PythonOperator(
        task_id="t2_calcular_metricas_eda",
        python_callable=calcular_metricas_eda,
        doc_md="Calcula media, brecha global y brechas por competencia desde el CSV.",
    )

    # ── TAREA 3: Evaluar pruebas estadísticas ─────────────────────────────────
    t3_estadistica = PythonOperator(
        task_id="t3_evaluar_pruebas_estadisticas",
        python_callable=evaluar_pruebas_estadisticas,
        doc_md="Lee resultados_estadisticos.json y valida los criterios de éxito.",
    )

    # ── TAREA 4: Generar reporte consolidado ──────────────────────────────────
    t4_reporte = PythonOperator(
        task_id="t4_generar_reporte",
        python_callable=generar_reporte_dag,
        doc_md="Consolida EDA + estadísticas y genera dag_reporte_final.json.",
    )

    # ── TAREA 5: Verificar API FastAPI ────────────────────────────────────────
    t5_api = PythonOperator(
        task_id="t5_verificar_api",
        python_callable=verificar_api,
        doc_md="Consulta /health de la API FastAPI para verificar que está activa.",
    )

    # ── FLUJO: Orden de ejecución ─────────────────────────────────────────────
    # t1 → t2 → t3 → t4
    #                  ↓
    #                 t5
    t1_verificar >> t2_eda >> t3_estadistica >> t4_reporte >> t5_api
