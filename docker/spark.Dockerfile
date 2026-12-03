# Image Spark du projet : Spark 4.2.1 + pilotes Python
FROM apache/spark:4.2.1-python3

USER root

# tzdata : fuseau horaire local
# numpy : MLlib
# elasticsearch : indexation des indicateurs
# pymongo : compatibilite temporaire pendant la migration

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m pip install --no-cache-dir numpy==2.2.6 pymongo==4.11.3 elasticsearch==8.17.2

ENV PATH=/opt/spark/bin:${PATH}

WORKDIR /projet