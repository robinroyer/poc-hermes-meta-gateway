FROM python:3.12-slim
RUN pip install --no-cache-dir "aiohttp>=3.10"
COPY server.py /app/server.py
CMD ["python", "/app/server.py"]
