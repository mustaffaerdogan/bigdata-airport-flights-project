FROM python:3.10-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .

# Python çıktısını buffer'lama (logların anında görünmesi için)
ENV PYTHONUNBUFFERED=1

CMD ["python","producer.py"]
