FROM postgres:16

# Install dependencies
RUN apt-get update && apt-get install -y \
    wget \
    gnupg \
    curl \
    net-tools \
    software-properties-common \
    make \
    gcc \
    librdkafka-dev \
    postgresql-server-dev-16 \
    git \
    python3 python3-pip python3-venv \
    libpq-dev \
    postgresql-12-pldebugger

# Install Java (Temurin JDK 8)
RUN wget -O - https://packages.adoptium.net/artifactory/api/gpg/key/public | gpg --dearmor > /usr/share/keyrings/adoptium.gpg && \
    echo "deb [signed-by=/usr/share/keyrings/adoptium.gpg] https://packages.adoptium.net/artifactory/deb/ bookworm main" > /etc/apt/sources.list.d/adoptium.list && \
    apt-get update && apt-get install -y temurin-8-jdk && \
    mkdir -p /usr/lib64 && \
    ln -sf /usr/lib/jvm/temurin-8-jdk-amd64/jre/lib/amd64/server/libjvm.so /usr/lib64/libjvm.so && \
    echo "/usr/lib/jvm/temurin-8-jdk-amd64/jre/lib/amd64/server" > /etc/ld.so.conf.d/jvm.conf && \
    ldconfig

# Set Java environment
ENV JAVA_HOME=/usr/lib/jvm/temurin-8-jdk-amd64
ENV LD_LIBRARY_PATH=${JAVA_HOME}/jre/lib/amd64/server:${LD_LIBRARY_PATH}
ENV CLASSPATH=/usr/lib/postgresql/*:${CLASSPATH}

# Install Python packages and Multicorn2
RUN pip3 install --break-system-packages multicorn requests && \
    git clone https://github.com/pgsql-io/multicorn2.git && \
    cd multicorn2 && make && make install

# Copy custom Python FDW
COPY postgresql/fdw/flink_fdw.py /usr/share/postgresql/extension/flink_fdw.py
COPY postgresql/fdw/flink_fdw.py /usr/local/lib/python3.11/dist-packages/flink_fdw.py
COPY postgresql/fdw/__init__.py /usr/local/lib/python3.11/dist-packages/__init__.py

# Copy custom JAR
COPY postgresql/jars/target/flink-jdbc-all-1.0-SNAPSHOT-jar-with-dependencies.jar /usr/lib/postgresql/
RUN chown postgres:postgres /usr/lib/postgresql/*.jar

# Compile JDBC_FDW
RUN git clone https://github.com/pgspider/jdbc_fdw.git && \
    cd jdbc_fdw && \
    make USE_PGXS=1 && \
    make install USE_PGXS=1

# Compile Kafka_FDW
RUN git clone https://github.com/adjust/kafka_fdw.git && \
    cd kafka_fdw && \
    make USE_PGXS=1 && \
    make install USE_PGXS=1

# Configure Java logging
RUN mkdir -p /etc/jdbc/conf && \
    echo "log4j.rootLogger=DEBUG, console\n\
log4j.appender.console=org.apache.log4j.ConsoleAppender\n\
log4j.appender.console.layout=org.apache.log4j.PatternLayout\n\
log4j.appender.console.layout.ConversionPattern=%d{yyyy-MM-dd HH:mm:ss} %-5p %c{1}:%L - %m%n" \
    > /etc/jdbc/conf/log4j.properties && \
    echo "jdbc.drivers=org.apache.flink.table.jdbc.FlinkDriver" > /etc/jdbc/conf/jdbc.properties

# Copy config files
COPY postgresql/scripts/* .
COPY postgresql/postgresql.conf /etc/postgresql/postgresql.conf
COPY postgresql/pg_hba.conf /etc/postgresql/pg_hba.conf
RUN chmod 600 /etc/postgresql/postgresql.conf /etc/postgresql/pg_hba.conf && \
    chown postgres:postgres /etc/postgresql/postgresql.conf /etc/postgresql/pg_hba.conf

# Start PostgreSQL with custom config
CMD ["postgres", "-c", "config_file=/etc/postgresql/postgresql.conf"]

