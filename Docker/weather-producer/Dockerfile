FROM mirror-docker.runflare.com/python

WORKDIR /app

COPY requirements.txt .
RUN pip install -i https://mirror-pypi.runflare.com/simple --no-cache-dir -r requirements.txt
# RUN pip -i https://mirror-pypi.runflare.com/simple install --no-cache-dir kafka-python

COPY weather_producer.py .

CMD ["python", "-u", "weather_producer.py"]