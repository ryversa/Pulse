FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir .
ENV PULSE_DATA_DIR=/data PULSE_DB=/data/warehouse.db
VOLUME /data
EXPOSE 8000
CMD ["uvicorn", "pulse.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
