FROM mlt/pyspark:v9

USER root

# 创建工作目录
RUN mkdir -p /opt/spark/work/data && \
    chown -R spark:spark /opt/spark/work && \
    chmod -R 755 /opt/spark/work

# 复制分析脚本
COPY --chown=spark:spark data_cleaning.py /opt/spark/work/
COPY --chown=spark:spark spark_sql_analysis.py /opt/spark/work/
COPY --chown=spark:spark performance_compare.py /opt/spark/work/

# 复制豆瓣电影数据集
COPY --chown=spark:spark douban_movies.csv /opt/spark/work/data/

# 设置默认工作目录
WORKDIR /opt/spark/work

USER spark
