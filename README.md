# fabric-vanguard

Ein Microsoft Fabric Data-Warehouse-Projekt mit Medallion-Architektur (Bronze-Silver-Gold) für Enterprise Data Analytics.

## Übersicht

Dieses Projekt implementiert eine moderne Datenplattform auf Basis von Microsoft Fabric mit:
- **PySpark-Notebooks** für ETL-Transformationen
- **Data Pipelines** für Orchestrierung
- **Lakehouse** für Delta Lake Storage
- **Semantic Models** für Power BI Reporting

## Architektur

```text
Landing Files (CSV)
        ↓
   Bronze Layer (Rohdaten)
        ↓
   Silver Layer (Bereinigt, Dedupliziert)
        ↓
   Gold Layer (Dimensionales Modell)
        ↓
   Power BI Reports
```

## Projektstruktur

```text
fabric-vanguard/
├── Notebooks/                    # PySpark ETL-Notebooks
│   ├── NB_TSC_Landing_Bronze     # Landing → Bronze Transformation
│   ├── NB_TSC_Bronze_Silver      # Bronze → Silver Transformation
│   └── NB_Silver_Gold_General    # Silver → Gold Transformation
├── Pipelines/                    # Orchestrierungs-Pipelines
│   ├── PIP_Master                # Master-Pipeline (Orchestrator)
│   ├── PIP_Source_Bronze         # Führt Landing→Bronze aus
│   ├── PIP_Bronze_Silver         # Führt Bronze→Silver aus
│   └── PIP_TSC_Silver_Gold       # Führt Silver→Gold aus
├── Lakehouse/                    # Delta Lake Storage
│   └── LH_FABRIC_DEMO_Allgemein  # Haupt-Lakehouse
├── Datasets/                     # Semantic Models & Reports
│   └── DS_Demo_General           # Power BI Semantic Model
└── Dataflows/                    # Dataflow-Transformationen
```

## Datenmodell

### Entitäten

| Entität          | Beschreibung         |
| ---------------- | -------------------- |
| **Artikel** | Produkte/Artikel |
| **Buchungszeilen** | Transaktionsdaten |
| **Kunden** | Kundenstammdaten |
| **Standorte** | Standortinformationen |
| **Datum** | Kalenderdimension |

### Gold Layer (Dimensionales Modell)

- `dim_Artikel` - Produktdimension
- `dim_Kunden` - Kundendimension
- `dim_Standorte` - Standortdimension
- `dim_Date` - Datumsdimension
- `fakt_Buchungszeilen` - Faktentabelle mit Umsatzberechnung

## Pipeline-Workflow

Die **PIP_Master**-Pipeline orchestriert den gesamten ETL-Prozess:

1. **PIP_Source_Bronze** → Lädt CSV-Dateien in Bronze-Tabellen
2. **PIP_Bronze_Silver** → Bereinigt Daten, erstellt Datumsdimension
3. **PIP_TSC_Silver_Gold** → Erstellt dimensionales Modell mit Faktentabelle

## Technologien

- **Microsoft Fabric** - Cloud Analytics Platform
- **Apache Spark / PySpark** - Datenverarbeitung
- **Delta Lake** - ACID-konforme Datenspeicherung
- **Power BI** - Business Intelligence & Reporting
- **TMDL** - Tabular Model Definition Language

## Spark-Konfiguration

| Parameter       | Wert    |
| --------------- | ------- |
| Driver Cores | 8 |
| Driver Memory | 56 GB |
| Executor Cores | 8 |
| Executor Memory | 56 GB |
| Runtime Version | 1.3 |

## Autoren

- Volker Daniel
- Julian Wienecke
