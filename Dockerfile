# 1. Use an official, lightweight Python runtime environment
FROM python:3.11-slim

# 2. Prevent Python from buffering outputs (helps see terminal logs in real-time)
ENV PYTHONUNBUFFERED True

# 3. Establish a working space inside the cloud machine
WORKDIR /app

# 4. Copy your local project files over to the cloud workspace
COPY . .

# 5. Install all your necessary data-cleaning libraries
RUN pip install --no-cache-dir flask gunicorn pandas numpy gspread oauth2client google-cloud-bigquery google-auth

# 6. Command to boot up the web server routing for Cloud Run

CMD exec gunicorn --bind :$PORT --workers 1 --threads 8 --timeout 600 main:app