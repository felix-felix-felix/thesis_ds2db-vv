FROM postgres:17.2

RUN apt-get update && apt-get install -y wget gnupg && \
    wget -O - https://packages.adoptium.net/artifactory/api/gpg/key/public | gpg --dearmor | \
    tee /usr/share/keyrings/adoptium-archive-keyring.gpg > /dev/null && \
    echo "deb [signed-by=/usr/share/keyrings/adoptium-archive-keyring.gpg] https://packages.adoptium.net/artifactory/deb/ bookworm main" | \
    tee /etc/apt/sources.list.d/adoptium.list && \
    apt-get update && apt-get install -y \
    temurin-8-jdk \
    curl \
    net-tools \
    gnupg \
    software-properties-common \
    make \
    gcc \
    postgresql-server-dev-17 \
    git \
    postgresql-12-pldebugger
RUN mkdir -p /usr/lib64 && \
    ln -sf /usr/lib/jvm/temurin-8-jdk-amd64/jre/lib/amd64/server/libjvm.so /usr/lib64/libjvm.so && \
    echo "/usr/lib/jvm/temurin-8-jdk-amd64/jre/lib/amd64/server" > /etc/ld.so.conf.d/jvm.conf && \
    ldconfig

# flink jdbs
#RUN cd /usr/lib/postgresql/ && \
#    wget https://repo1.maven.org/maven2/org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar && \
#    wget https://repo1.maven.org/maven2/org/slf4j/slf4j-reload4j/1.7.36/slf4j-reload4j-1.7.36.jar && \
 #   wget https://repo1.maven.org/maven2/log4j/log4j/1.2.17/log4j-1.2.17.jar && \
#    wget https://repo1.maven.org/maven2/org/apache/flink/flink-sql-jdbc-driver-bundle/1.19.0/flink-sql-jdbc-driver-bundle-1.19.0.jar && \
#    wget https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.2.0-1.19/flink-connector-jdbc-3.2.0-1.19.jar

# multicorn 
# Python for Multicorn
RUN apt-get update && apt-get install -y \
    python3 python3-pip python3-venv \
    postgresql-server-dev-17 \
    git make gcc \
    libpq-dev
RUN pip3 install --break-system-packages multicorn
RUN pip3 install --break-system-packages requests
RUN git clone https://github.com/pgsql-io/multicorn2.git && \
    cd multicorn2 && \
    make && make install
COPY postgresql/fdw/flink_fdw.py /usr/share/postgresql/extension/flink_fdw.py
COPY postgresql/fdw/flink_fdw.py /usr/local/lib/python3.11/dist-packages/flink_fdw.py
COPY postgresql/fdw/__init__.py /usr/local/lib/python3.11/dist-packages/__init__.py


COPY postgresql/jars/target/flink-jdbc-all-1.0-SNAPSHOT-jar-with-dependencies.jar /usr/lib/postgresql/

RUN chown postgres:postgres /usr/lib/postgresql/*.jar

#RUN echo "jdbc.drivers=org.apache.flink.table.jdbc.FlinkDriver" > /var/lib/postgresql/jdbc.properties
#RUN export CLASSPATH=/usr/lib/postgresql/flink-sql-jdbc-driver-bundle-1.19.0.jar:/usr/lib/postgresql/slf4j-api-1.7.36.jar:/usr/lib/postgresql/slf4j-sqlreload4j-1.7.36.jar:/usr/lib/postgresql/log4j-1.2.17.jar
RUN git clone https://github.com/pgspider/jdbc_fdw.git && \
    cd jdbc_fdw && \
    make USE_PGXS=1 && \
    make install USE_PGXS=1

# Add environment variables for Java
ENV JAVA_HOME=/usr/lib/jvm/temurin-8-jdk-amd64
ENV LD_LIBRARY_PATH=${JAVA_HOME}/jre/lib/amd64/server:${LD_LIBRARY_PATH}
ENV CLASSPATH=/usr/lib/postgresql/*:${CLASSPATH}
# Create directory for JDBC configuration
RUN mkdir -p /etc/jdbc/conf && \
    echo "log4j.rootLogger=DEBUG, console\n\
log4j.appender.console=org.apache.log4j.ConsoleAppender\n\
log4j.appender.console.layout=org.apache.log4j.PatternLayout\n\
log4j.appender.console.layout.ConversionPattern=%d{yyyy-MM-dd HH:mm:ss} %-5p %c{1}:%L - %m%n" \
    > /etc/jdbc/conf/log4j.properties

#COPY postgresql/scripts/setup/init.sql /docker-entrypoint-initdb.d/init.sql

# Create a directory for Java configuration
RUN mkdir -p /etc/jdbc/conf && \
    echo "jdbc.drivers=org.apache.flink.table.jdbc.FlinkDriver" > /etc/jdbc/conf/jdbc.properties
COPY postgresql/scripts/* .
COPY postgresql/postgresql.conf /etc/postgresql/postgresql.conf
COPY postgresql/pg_hba.conf /etc/postgresql/pg_hba.conf
RUN chmod 600 /etc/postgresql/postgresql.conf && \
    chmod 600 /etc/postgresql/pg_hba.conf && \
    chown postgres:postgres /etc/postgresql/postgresql.conf && \
    chown postgres:postgres /etc/postgresql/pg_hba.conf
CMD ["postgres", "-c", "config_file=/etc/postgresql/postgresql.conf"]
