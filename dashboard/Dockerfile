FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir flask oracledb
COPY . /app
CMD ["python", "app.py"]
