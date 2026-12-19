# Build from the repository root:  docker build -f docker/simulator/Dockerfile -t sensor-lakehouse/simulator:0.1.0 .
FROM python:3.11-slim

WORKDIR /app
COPY simulator/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY simulator/sensor_simulator.py .

USER 10001
ENTRYPOINT ["python", "-u", "sensor_simulator.py"]
