FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
# Config, secrets (.env) and run output live in volumes so they survive upgrades.
VOLUME ["/app/config", "/app/output"]
EXPOSE 8765
ENV SIGCOM_ALLOW_HOST=localhost
CMD ["python", "-m", "sigcom", "serve", "--host", "0.0.0.0", "--port", "8765", "--no-browser"]
