# Owner: E. UI image has no JVM or Spark; statistics run in the existing Spark image.
FROM python:3.11-slim
WORKDIR /app
COPY deploy/serving/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY src/cryptopipe /app/src/cryptopipe
COPY tests/fixtures/gold /app/fixtures
# COPY keeps the build host's file mode (660 under umask 007): make the code readable for uid 10001.
RUN chmod -R a+rX /app/src /app/fixtures
ENV PYTHONPATH=/app/src SERVING_FIXTURES=/app/fixtures SERVING_MODE=live
USER 10001:10001
EXPOSE 8501
CMD ["streamlit", "run", "src/cryptopipe/serving/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true", "--browser.gatherUsageStats=false"]
