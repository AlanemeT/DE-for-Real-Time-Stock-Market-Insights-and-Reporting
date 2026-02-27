FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# ✅ copy the correct code folder
COPY app ./app

CMD ["python", "-m", "app.main"]
