FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY wp/ wp/
COPY serve.py .
# non-root, read-only model: least privilege inside the container too
RUN useradd -m wp && chown -R wp /app
USER wp
CMD ["python", "serve.py"]
