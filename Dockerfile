# Stage 1: Build Flink Stream Application
FROM maven:3.5-jdk-8-alpine AS build-flink
WORKDIR /app/stream

# Copy pom.xml and download dependencies
COPY flink-stream-app/pom.xml .
RUN mvn dependency:go-offline

# Copy source code
COPY flink-stream-app/src/main/java/org/example/ ./src/main/java/

# Build the application
RUN mvn clean package -DskipTests

# Stage 2: Set up PostgreSQL with FDW and Initialize Database
FROM ubuntu:22.04
#AS postgres-setup
ENV DEBIAN_FRONTEND=noninteractive
ENV JAVA_VERSION=8
ENV POSTGRESSQL_VERSION=16

WORKDIR /app/stream
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        gcc \
        libc-dev \
        make \
        cmake \
        ca-certificates \
        git \
        libssl-dev \
        alien \
        curl \
        openjdk-${JAVA_VERSION}-jdk \
        gpg  \
        gnupg2  \
        software-properties-common  \
        apt-transport-https  \
        lsb-release  \
        mysql-client \
        libmysqlclient-dev \
        build-essential \
        libpq-dev \
        default-jdk \
    && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc| gpg --dearmor -o /etc/apt/trusted.gpg.d/postgresql.gpg
RUN echo "deb http://apt.postgresql.org/pub/repos/apt/ `lsb_release -cs`-pgdg main" | tee  /etc/apt/sources.list.d/pgdg.list

RUN apt-get update &&  apt-get install -y --no-install-recommends \
                              postgresql-16 \
                              postgresql-server-dev-16 \
                              odbc-postgresql \
                              unixodbc-dev \
                              openjdk-${JAVA_VERSION}-jdk-headless 



ARG CHECK_COMMAND="arch"

RUN if $CHECK_COMMAND | grep -q "aarch64"; then \
        ln -s /usr/lib/jvm/java-${JAVA_VERSION}-openjdk-arm64/jre/lib/aarch64/server/libjvm.so /usr/lib/libjvm.so; \
    else \
        ln -s /usr/lib/jvm/java-${JAVA_VERSION}-openjdk-amd64/jre/lib/amd64/server/libjvm.so /usr/lib/libjvm.so; \
    fi

RUN git clone https://github.com/pgspider/jdbc_fdw.git \
    && cd jdbc_fdw \
    && make clean  USE_PGXS=1 && make install  USE_PGXS=1



# Copy database setup scripts
WORKDIR /docker-entrypoint-initdb.d
COPY db/setup.sql .
COPY db/join.sql .


# Initialize the database
RUN chmod +x setup.sql join.sql

#FROM ubuntu:22.04 AS final


# Install Flink
ENV FLINK_VERSION=1.20.0
ENV SCALA_VERSION=2.12
ENV FLINK_HOME=/opt/flink

RUN curl -L "https://downloads.apache.org/flink/flink-${FLINK_VERSION}/flink-${FLINK_VERSION}-bin-scala_${SCALA_VERSION}.tgz" \
    | tar -xz -C /opt && \
    mv /opt/flink-${FLINK_VERSION} ${FLINK_HOME}


ENV PATH=${FLINK_HOME}/bin:$PATH

# Copy the built Flink application JAR
COPY --from=build-flink /app/stream/target/flink-stream-app-1.0-SNAPSHOT.jar /flink/stream-job.jar

# Install flink sql jdbc driver 
RUN curl https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-jdbc-driver-bundle/${FLINK_VERSION}/flink-sql-jdbc-driver-bundle-${FLINK_VERSION}.jar -O
RUN mv flink-sql-jdbc-driver-bundle-${FLINK_VERSION}.jar /usr/share/postgresql/16/extension/


RUN curl -O https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-jdbc-driver-bundle/1.20.0/flink-sql-jdbc-driver-bundle-1.20.0.jar

RUN cp flink-sql-jdbc-driver-bundle-1.20.0.jar $(pg_config --pkglibdir)


# Copy PostgreSQL setup
#COPY --from=postgres-setup /docker-entrypoint-initdb.d /docker-entrypoint-initdb.d

# Copy the startup script
COPY start-services.sh /usr/local/bin/start-services.sh

# Make the script executable
RUN chmod +x /usr/local/bin/start-services.sh

# Expose PostgreSQL and Flink ports
EXPOSE 5432 8081
USER postgres
# Environment variables for PostgreSQL
ENV POSTGRES_DB=project_db
ENV POSTGRES_USER=postgres
ENV POSTGRES_PASSWORD=postgres

# Start PostgreSQL and Flink

# Set the entrypoint
#CMD service postgresql start && flink run /flink/stream-job.jar
#CMD ["tail", "-f", "/dev/null"]
#CMD ["/usr/local/bin/start-services.sh","-n", "postgres"]
ENTRYPOINT ["/usr/local/bin/start-services.sh"]
