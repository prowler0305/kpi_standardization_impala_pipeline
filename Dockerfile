FROM eng-docker-dev.artifactory.uscc.com/uscc-centos-py36-ora12c:Apr21

WORKDIR /app
ADD . /app
RUN yum install gcc glibc-devel gcc-c++ openssl cyrus-sasl-devel krb5-libs krb5-workstation librdkafka-devel krb5-devel gperftools gperftools-devel -y \
    && yum clean all
ENV LD_PRELOAD="/usr/lib64/libtcmalloc_minimal.so.4"
RUN pip install --upgrade pip
RUN pip install --no-cache-dir -r requirements.txt
RUN chmod +x /app/start_adp_oracle_pipeline.sh
EXPOSE 8080
#CMD /app/start_adp_oracle_pipeline.sh
CMD ["python3.6", "app.py", "runserver"]
