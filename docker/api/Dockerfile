# API of the web app (src/cryptopipe/api): no Spark, no JVM. The same image runs the live price publisher.
# Build context = repo root (deploy/scripts/build-images.sh).
FROM python:3.11-slim
WORKDIR /app
COPY docker/api/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY src/cryptopipe /app/src/cryptopipe
COPY conf/symbols.yaml /app/conf/symbols.yaml
# COPY keeps the build host's file mode (660 under umask 007): make the code readable for uid 10001.
RUN chmod -R a+rX /app
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1 CRYPTO_SYMBOLS_FILE=/app/conf/symbols.yaml
USER 10001:10001
RUN python -c "import cryptopipe.api.app, cryptopipe.api.publisher"
EXPOSE 8000
CMD ["uvicorn", "cryptopipe.api.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
