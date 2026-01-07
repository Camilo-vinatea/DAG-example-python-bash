# ETL Toll Data Pipeline con Apache Airflow

Este proyecto implementa un **pipeline ETL** utilizando **Apache Airflow**. El flujo descarga un dataset comprimido, lo descomprime, extrae información de diferentes formatos (CSV, TSV y texto de ancho fijo), consolida los datos y finalmente aplica una transformación antes de almacenarlos. Se proporcionan dos versiones, utilizando operadores python y bash en cada caso.

---

## 📌 Descripción del DAG

- **DAG ID:** `ETL_toll_data`  
- **Descripción:** Apache Airflow Proyecto Final
- **Frecuencia de ejecución:** Una vez al día
- **Propietario:** `dummy_user`  
- **Notificaciones:** Se envían correos en caso de fallo o reintento  

---

## ⚙️ Flujo de tareas

El pipeline está compuesto por las siguientes tareas:

1. **`download_dataset`**  
   Descarga el archivo comprimido `tolldata.tgz` desde un bucket S3.

2. **`untar_dataset`**  
   Extrae el contenido del archivo `.tgz` en el directorio de staging.

3. **`extract_data_from_csv`**  
   Procesa `vehicle-data.csv` y guarda las primeras 4 columnas en `csv_data.csv`.

4. **`extract_data_from_tsv`**  
   Procesa `tollplaza-data.tsv` y guarda las columnas 5 a 7 en `tsv_data.csv`.

5. **`extract_data_from_fixed_width`**  
   Procesa `payment-data.txt` extrayendo un segmento de ancho fijo (posiciones 58 a 66) y lo guarda en `fixed_width_data.csv`.

6. **`consolidate_data`**  
   Combina los tres archivos (`csv_data.csv`, `tsv_data.csv`, `fixed_width_data.csv`) en un único archivo `extracted_data.csv`.

7. **`transform_data`**  
   Convierte a mayúsculas el campo de la cuarta columna en `extracted_data.csv` y guarda el resultado en `transformed_data.csv`.

---

## 📂 Estructura de directorios
```text
/home/project/airflow/dags/python_etl/ │ ├── staging/ │   ├── tolldata.tgz │   ├── extracted/ │   │   ├── vehicle-data.csv │   │   ├── tollplaza-data.tsv │   │   ├── payment-data.txt │   ├── csv_data.csv │   ├── tsv_data.csv │   ├── fixed_width_data.csv │   ├── extracted_data.csv │   └── transformed_data.csv └── etl_toll_data_dag.py   # Script principal del DAG
```

---

## 🚀 Requisitos

- Python 3.x  
- Apache Airflow  
- Librerías adicionales:
  - `requests`
  - `tarfile`
  - `csv`
  - `os`
  - `datetime`

Instalación rápida de dependencias:

```bash
pip install apache-airflow requests
