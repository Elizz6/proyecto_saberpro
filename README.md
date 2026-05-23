# Análisis Descriptivo de Brechas Socioeconómicas y Desempeño Académico
## Pruebas Saber Pro — Departamento del Cauca (2018–2022)

**Autoras:** Claudia Elizabeth Mejía Cuásquer · Yaseni Silva Bolaños
**Tutor:** Francisco Javier Ovando
**Institución:** Corporación Universitaria Comfacauca — Unicomfacauca
**Diplomado:** Ingeniería y Ciencia de Datos Aplicada (2026-1)

---

## Descripción del proyecto

Análisis descriptivo y exploratorio de las brechas de desempeño académico en las
Pruebas Saber Pro (2018-2022) del departamento del Cauca, aplicando la metodología
CRISP-DM con PySpark, Python, MySQL y Power BI.

**Dataset:** Resultados Únicos Saber Pro — ICFES / datos.gov.co
**Registros nacionales:** 1.217.482 | **Registros Cauca 2018-2022:** ~20.598

---

## Estructura del proyecto

```
mi_proyecto_analitica_mejias/
├── data/
│   ├── raw/                  # Dataset CSV original Saber Pro
│   └── processed/            # Dataset limpio (Parquet + CSV)
├── notebooks/
│   ├── 00_setup_proyecto.ipynb
│   ├── 01_exploracion.ipynb
│   ├── 02_limpieza.ipynb
│   ├── 03_eda.ipynb
│   ├── 04_modelado.ipynb
│   ├── 05_evaluacion.ipynb
│   ├── 06_deployment.ipynb
│   └── 07_mlflow.ipynb
├── api/
│   └── app.py                # FastAPI
├── src/                      # Código Python reutilizable
├── models/                   # Resultados estadísticos (.json)
├── reports/
│   └── figures/              # Gráficos exportados
├── requirements.txt
├── .gitignore
└── README.md
```

---

## Stack tecnológico

| Herramienta | Uso |
|---|---|
| **PySpark** | Procesamiento de 1.2M registros |
| **Python + pandas** | Análisis y visualización |
| **scipy** | Kruskal-Wallis, Mann-Whitney, Spearman |
| **MySQL 8.0** | Almacenamiento del dataset procesado |
| **FastAPI** | API REST con resultados del análisis |
| **MLflow** | Tracking de métricas estadísticas |
| **Power BI** | Dashboard ejecutivo interactivo |
| **GitHub** | Control de versiones |

---

## Pruebas estadísticas implementadas

- **Kruskal-Wallis** — diferencias por estrato, educación de padres, horas de trabajo
- **Mann-Whitney U** — diferencias oficial vs privada
- **Correlación de Spearman** — asociación variables socioeconómicas vs puntajes
- **Eta cuadrado (η²)** — tamaño del efecto

---

## Instalación

```bash
# 1. Activar entorno virtual
.venv\Scripts\Activate.ps1  # Windows PowerShell

# 2. Instalar dependencias
pip install -r requirements.txt

# 3. Ejecutar notebooks en orden
jupyter notebook
```