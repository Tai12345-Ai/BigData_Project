FROM apache/spark:3.5.9-python3@sha256:af02a459c8706e031c835c16f9db3c463816776e2543dd0f828af65606bcf392

USER root
COPY --from=lake-jars --chmod=0644 /*.jar /opt/spark/jars/

COPY openalex_lake /opt/openalex/openalex_lake
COPY sql /opt/openalex/sql
COPY scripts/spark_pipeline.py /opt/openalex/spark_pipeline.py
COPY evidence/w1/openalex_smoke.lock.json /opt/openalex/openalex_smoke.lock.json
ENV PYTHONPATH=/opt/openalex
ENV PYSPARK_PYTHON=python3
USER 185
