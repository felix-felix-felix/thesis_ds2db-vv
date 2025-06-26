FROM confluentinc/cp-kafka:7.6.0

#USER root
#
## Install Python and build dependencies
## the reason i wanted to use flink - i hate redhat
#RUN curl -sL https://packages.confluent.io/rpm/7.6/archive.key | gpg --dearmor > /etc/pki/rpm-gpg/RPM-GPG-KEY-confluent \
 #&& echo -e "[Confluent.dist]\nname=Confluent repository (dist)\nbaseurl=https://packages.confluent.io/rpm/7.6/7\nenabled=1\ngpgcheck=0" > /etc/yum.repos.d/confluent.repo \
 #&& microdnf update -y \
 #&& microdnf install -y \
      #python3 python3-pip gcc python3-devel libffi-devel make librdkafka-devel \
 #&& pip3 install --no-cache-dir --only-binary=:all: confluent-kafka \
 #&& microdnf clean all
#
## Set working directory
#WORKDIR /app
#
## Copy source files
#COPY kafka/src/ src/
COPY kafka/conf/ conf/
