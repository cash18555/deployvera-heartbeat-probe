FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY heartbeat.py /app/heartbeat.py
RUN mkdir -p /app/data
EXPOSE 8080
CMD ["python3", "/app/heartbeat.py"]
