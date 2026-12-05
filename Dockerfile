FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    BOOK_REC_HOST=0.0.0.0 \
    BOOK_REC_PORT=8000 \
    BOOK_REC_DB_PATH=/var/lib/book_rec_features/state.db \
    BOOK_REC_POLICY_PATH=/app/configs/reader_feature_policy.json

WORKDIR /app

RUN mkdir -p /var/lib/book_rec_features /var/lib/book_rec_features/reports

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY src ./src
COPY tests ./tests
COPY sample_data ./sample_data

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3)" || exit 1

CMD ["python3", "-m", "book_rec_features.server", "--host", "0.0.0.0", "--port", "8000"]
