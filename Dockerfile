FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY market_probe.py /app/market_probe.py
EXPOSE 8080
CMD ["python3","/app/market_probe.py"]
