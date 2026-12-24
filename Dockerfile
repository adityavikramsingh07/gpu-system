FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends redis-server && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements-demo.txt .
RUN pip install --no-cache-dir -r requirements-demo.txt
COPY . .
RUN useradd -m app && chown -R app /app
USER app
ENV PORT=8080
EXPOSE 8080
CMD ["python", "scripts/run_demo.py"]
