FROM docker.arvancloud.ir/apache/airflow:3.2.1

USER airflow

# Install Python dependencies
COPY requirements/requirements-airflow.txt /temp/
RUN pip install --no-cache-dir -i https://pypi.devneeds.ir/simple/ -r /temp/requirements-airflow.txt