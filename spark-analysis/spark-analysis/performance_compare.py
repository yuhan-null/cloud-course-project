"""
A-3: 性能对比与 Amdahl 分析
选取 A-2 查询1 (电影类型聚合) 进行 Pandas vs PySpark 性能对比
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, split, count, avg, round as spark_round
import time
import sys

spark = SparkSession.builder \
    .appName("DoubanMovies-PerformanceCompare") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()

print("=" * 60)
print("[A-3] 性能对比: Pandas vs PySpark")
print("=" * 60)

# ============ 获取 executor 数量 ============
sc = spark.sparkContext
total_cores = sc.defaultParallelism
# 获取 executor 实例数 (通过 Spark REST API 或属性)
executor_count = int(sc.getConf().get("spark.executor.instances",
                                       sc.getConf().get("spark.dynamicAllocation.minExecutors", "1")))
print(f"当前配置: defaultParallelism={total_cores}, executorInstances≈{executor_count}")

# ============ 数据加载（同时加载到 Pandas 和 Spark） ============
DATA_PATH = "/opt/spark/work/data/douban_movies.csv"

# --- Spark DataFrame ---
df_spark = spark.read.option("header", "true").option("inferSchema", "true").csv(DATA_PATH)
total_rows = df_spark.count()
print(f"数据规模: {total_rows} 行")

# --- Pandas DataFrame（用于单机对比）---
print("\n>>> 使用 Pandas 加载数据...")
t_pandas_load = time.time()
df_pandas = df_spark.toPandas()  # 先通过 Spark 加载再转 Pandas（避免直接 CSV 解析差异）
pandas_load_time = time.time() - t_pandas_load
print(f"Pandas 数据加载时间: {pandas_load_time:.2f}s, shape={df_pandas.shape}")

# ====================================================================
# 查询定义: 电影类型统计 — 各类型数量、平均评分
# ====================================================================
print("\n" + "=" * 60)
print("测试查询: 电影类型 GROUP BY 聚合统计")
print("=" * 60)

# ============ 方法1: Pandas 实现 ============
def pandas_genre_agg(df):
    """Pandas 版: 拆分 genres → explode → groupby agg"""
    df_copy = df[['movie_id', 'rating_score', 'rating_count', 'genres']].copy()
    df_copy['genres'] = df_copy['genres'].fillna('其他')
    # explode: 将 '剧情/爱情' 拆成多行
    df_copy = df_copy.dropna(subset=['genres'])
    df_exploded = df_copy.assign(
        genre=df_copy['genres'].str.split('/')
    ).explode('genre')
    df_exploded['genre'] = df_exploded['genre'].str.strip()
    # 过滤空 genre
    df_exploded = df_exploded[df_exploded['genre'] != '']
    # groupby agg
    result = df_exploded.groupby('genre').agg(
        movie_count=('movie_id', 'count'),
        avg_rating=('rating_score', 'mean'),
        avg_rating_count=('rating_count', 'mean')
    ).reset_index()
    result = result[result['movie_count'] >= 50]
    result = result.sort_values('movie_count', ascending=False).head(15)
    result['avg_rating'] = result['avg_rating'].round(2)
    result['avg_rating_count'] = result['avg_rating_count'].round(0)
    return result

print("\n>>> Pandas 执行...")
t_pd = time.time()
pandas_result = pandas_genre_agg(df_pandas)
pandas_time = time.time() - t_pd
print(f"Pandas 完成, 耗时: {pandas_time:.2f}s")
print(pandas_result.to_string(index=False))

# ============ 方法2: PySpark DataFrame API 实现 ============
print("\n>>> PySpark DataFrame API 执行...")
t_spark = time.time()

# 注册临时视图用于 SQL
df_spark.createOrReplaceTempView("movies")

query_sql = """
WITH genre_exploded AS (
    SELECT movie_id, rating_score, rating_count, TRIM(genre) AS genre
    FROM movies
    LATERAL VIEW explode(split(genres, '/')) t AS genre
)
SELECT
    genre,
    COUNT(*) AS movie_count,
    ROUND(AVG(rating_score), 2) AS avg_rating,
    ROUND(AVG(rating_count), 0) AS avg_rating_count
FROM genre_exploded
WHERE genre != '' AND genre != '其他' AND genre IS NOT NULL
GROUP BY genre
HAVING COUNT(*) >= 50
ORDER BY movie_count DESC
LIMIT 15
"""

spark_result = spark.sql(query_sql)
# Force execution
spark_result.collect()
spark_time = time.time() - t_spark
print(f"PySpark 完成, 耗时: {spark_time:.2f}s")
spark_result.show(15, truncate=False)

# ====================================================================
# 性能汇总
# ====================================================================
print("\n" + "=" * 60)
print("性能对比汇总")
print("=" * 60)
print(f"{'方法':<25} {'耗时(s)':<12} {'加速比':<10}")
print("-" * 50)
print(f"{'Pandas (单机)':<25} {pandas_time:<12.2f} {'1.00x (基准)':<10}")
print(f"{'PySpark (executorInstances≈' + str(executor_count) + ')':<25} {spark_time:<12.2f} {pandas_time/spark_time:<10.2f}x")

# ====================================================================
# Amdahl 定律分析
# ====================================================================
print("\n" + "=" * 60)
print("Amdahl 定律分析")
print("=" * 60)

# 假设: 单机 Pandas 时间包含可并行部分(计算)和串行部分(IO/解析)
# T(1) = pandas_time
# T(p) = spark_time (current parallelism)
# Amdahl: S(p) = 1 / ((1-f) + f/p)
# 其中 f 是可并行化比例

S_observed = pandas_time / spark_time  # 实际加速比

# 使用 executor_count 作为并行度 p（近似）
p = max(executor_count, 1)

# 反推可并行比例 f
# S = 1 / ((1-f) + f/p)
# (1-f) + f/p = 1/S
# 1 - f + f/p = 1/S
# 1 - f(1 - 1/p) = 1/S
# f(1 - 1/p) = 1 - 1/S
# f = (1 - 1/S) / (1 - 1/p)
if p > 1 and S_observed > 1:
    f = (1 - 1/S_observed) / (1 - 1/p)
    f = min(f, 1.0)  # clamp
else:
    f = 0.0

print(f"观测加速比 S({p}) = {S_observed:.2f}")
print(f"反推可并行比例 f = {f:.3f} ({f*100:.1f}%)")

# 绘制 Amdahl 理论曲线 vs 实测
print(f"\n{'并行度 p':<10} {'理论加速比':<12} {'实测加速比':<12}")
print("-" * 40)
for pi in [1, 2, 4, 8]:
    if pi == 1:
        S_theory = 1.0
    else:
        S_theory = 1.0 / ((1 - f) + f / pi)
    if pi == p:
        S_actual = S_observed
    else:
        S_actual = "N/A"
    print(f"{pi:<10} {S_theory:<12.3f} {str(S_actual):<12}")

# 理论最大加速比（p→∞）
S_inf = 1.0 / (1 - f) if f < 1.0 else float('inf')
print(f"\n理论最大加速比 S(∞) = {S_inf:.3f} (受串行部分 {1-f:.1%} 限制)")

print("\n--- 为何未达线性加速 ---")
print(f"1. 数据IO开销: CSV 解析和反序列化约占用 {pandas_load_time:.1f}s, 这部分无法被多 executor 加速")
print(f"2. 通信开销: Shuffle/Exchange 阶段数据跨 executor 传输,"
      f" explode + groupBy 触发全量 shuffle")
print(f"3. 调度延迟: Driver → Executor 任务分发、序列化有固定开销")
print(f"4. 数据倾斜: 部分 genre (如'剧情')占比极高, 导致个别 partition 成为瓶颈")
print(f"5. 可并行比例 f={f:.3f}: 查询中 explode+groupBy 需 shuffle, 限制了并行效率")

print("\n>>> A-3 性能对比完成!")

spark.stop()
