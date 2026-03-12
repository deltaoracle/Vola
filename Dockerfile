# Use Alpine as the base image
FROM alpine:3.18

# Install necessary dependencies, including curl, Java, and Python packages
RUN apk add --no-cache \
    openjdk17 \
    python3 \
    py3-pip \
    bash \
    libc6-compat \
    gcc \
    python3-dev \
    musl-dev \
    postgresql-dev \
    linux-headers \
	g++ \
	gfortran \
	lapack-dev \
	openblas-dev \
    curl \
    && pip3 install --upgrade pip \
    && pip3 install \
    jupyter==1.1.1 \
    pyspark==4.0.0 \
    numpy==2.3.2 \
    tenacity==9.1.2 \
    pandas==2.3.2 \
    psycopg2==2.9.10 \
    sqlalchemy \
    openpyxl==3.1.5 \
    azure-storage-blob==12.26.0 \
    notebook==7.4.5 \
    azure-identity==1.24.0 \
    azure-keyvault-secrets==4.10.0 \
    papermill==2.6.0 \
    flask \
    fsspec==2025.9.0 \
    openai==1.106.0 \
    && curl -O https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.5.4/postgresql-42.5.4.jar \
    && mkdir -p /opt/spark/jars \
    && mv postgresql-42.5.4.jar /opt/spark/jars/

WORKDIR /app

COPY . /app

# Expose the port for Jupyter Notebook
EXPOSE 5000

# Start Jupyter Notebook
CMD ["python3", "app_starter.py"]
