FROM python:3.13-slim

WORKDIR /app

COPY loadgen/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY api/node/v1/node.proto ./proto/node.proto
RUN mkdir generated && \
    python -m grpc_tools.protoc \
      -I./proto \
      --python_out=./generated \
      --grpc_python_out=./generated \
      ./proto/node.proto

COPY loadgen/benchmark.py loadgen/benchmark_audit.py loadgen/scenario.py loadgen/recorder.py loadgen/locustfile.py ./

ENV PYTHONPATH=/app/generated:/app

ENTRYPOINT ["locust", "-f", "/app/locustfile.py"]
