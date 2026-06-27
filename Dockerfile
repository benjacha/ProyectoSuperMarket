FROM apache/airflow:2.8.1-python3.10

# Copiamos el archivo de requerimientos al contenedor
COPY requirements.txt /requirements.txt
COPY scripts/ /opt/airflow/scripts/

# Instalamos las dependencias como el usuario 'airflow'
USER airflow
RUN pip install --no-cache-dir -r /requirements.txt
