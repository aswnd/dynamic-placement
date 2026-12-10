FROM python:3.13-slim

WORKDIR /app

COPY forecast/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY loadgen/scenario.py ./scenario.py
COPY forecast/service.py ./service.py

ENTRYPOINT ["python", "/app/service.py"]
