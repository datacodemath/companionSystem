FROM docker.io/library/python:3.12-slim@sha256:05a994d2344eb364cc186910f4fc8786a38215f39f00d0acc25bff33a08f4177
WORKDIR /app
COPY requirements-oci.txt .
RUN python -m pip install --disable-pip-version-check --no-cache-dir --no-compile \
    --only-binary=:all: --require-hashes -r requirements-oci.txt \
    && python -m pip check
COPY profile_os ./profile_os
COPY life_mcp ./life_mcp
ENV PROFILE_OS_DATA_DIR=/app/data
EXPOSE 8000 8080 8091
CMD ["uvicorn", "profile_os.api:app", "--host", "0.0.0.0", "--port", "8000"]
