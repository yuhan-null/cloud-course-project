"""
A-1: 数据清洗与分析
豆瓣电影数据集 — 缺失值处理、数据清洗前后对比
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, mean, stddev, min, max, when, isnan, lit

spark = SparkSession.builder \
    .appName("DoubanMovies-DataCleaning") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()

# 尝试从 OBS 读取，失败则使用本地/镜像内路径
DATA_PATH = "s3a://course-bucket/douban_movies.csv"
try:
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(DATA_PATH)
except Exception:
    df = spark.read.option("header", "true").option("inferSchema", "true").csv("/opt/spark/work/data/douban_movies.csv")

print("=" * 60)
print("[A-1] 豆瓣电影数据清洗")
print("=" * 60)

# ==================== 1. 原始数据概览 ====================
print("\n>>> 步骤1: 原始数据 Schema")
df.printSchema()
print(f"\n总行数: {df.count()}")
print("\n>>> 前5行:")
df.show(5, truncate=50)

# ==================== 2. 缺失值统计 ====================
print("\n>>> 步骤2: 各字段缺失值统计")
total_rows = df.count()
missing_counts = df.select([
    count(when(col(c).isNull() | (col(c) == ""), c)).alias(c)
    for c in df.columns
])
missing_counts.show()
print("\n缺失值占比:")
for c in df.columns:
    null_count = df.filter(col(c).isNull() | (col(c) == "")).count()
    pct = null_count / total_rows * 100
    print(f"  {c}: {null_count} ({pct:.2f}%)")

# ==================== 3. 缺失值处理 ====================
print("\n>>> 步骤3: 缺失值处理")

# 策略1 — summary: 缺失占比高(28.5%)，对分析影响小，dropna
# 理由: summary 是长文本摘要，不参与聚合统计，缺失行可直接删除
print("  [策略1] summary 缺失 → dropna (摘要不参与聚合分析，删除不损失有效信息)")
df_clean = df.dropna(subset=["summary"])

# 策略2 — year: 缺失占比较低(~3%)，用年份中位数填充
# 理由: year 是时间维度关键字段，中位数对有偏分布更鲁棒
median_year = df_clean.stat.approxQuantile("year", [0.5], 0.01)[0]
print(f"  [策略2] year 缺失 → fillna(中位数={median_year}) (时间维度关键字段，中位数对长尾分布鲁棒)")
df_clean = df_clean.fillna({"year": median_year})

# 策略3 — rating_score: 缺失占比较低(~5%)，用均值填充
# 理由: 评分为连续数值，均值填充保持整体分布不变
mean_rating = df_clean.select(mean(col("rating_score"))).first()[0]
print(f"  [策略3] rating_score 缺失 → fillna(均值={mean_rating:.2f}) (连续数值字段，均值填充不改变整体分布)")
df_clean = df_clean.fillna({"rating_score": mean_rating})

# 策略4 — directors: 缺失占比~13%，填充为"未知"
# 理由: 导演为类别字段，fillna("未知") 保留该行的其他可用信息
print(f"  [策略4] directors 缺失 → fillna('未知') (类别字段，标记未知保留该行其他有效数据)")
df_clean = df_clean.fillna({"directors": "未知"})

# 策略5 — genres: 缺失占比~8%，填充为"其他"
print(f"  [策略5] genres 缺失 → fillna('其他') (类别字段，标记其他不影响分类分析)")
df_clean = df_clean.fillna({"genres": "其他"})

# country 只有3条缺失，直接删除
df_clean = df_clean.dropna(subset=["countries"])

# ==================== 4. 清洗前后对比 ====================
print("\n>>> 步骤4: 清洗前后统计对比")
print(f"清洗前总行数: {total_rows}")
print(f"清洗后总行数: {df_clean.count()}")

print("\n--- 清洗前 rating_score 统计 ---")
df.select(
    mean(col("rating_score")).alias("mean"),
    stddev(col("rating_score")).alias("std"),
    min(col("rating_score")).alias("min"),
    max(col("rating_score")).alias("max")
).show()

print("--- 清洗后 rating_score 统计 ---")
df_clean.select(
    mean(col("rating_score")).alias("mean"),
    stddev(col("rating_score")).alias("std"),
    min(col("rating_score")).alias("min"),
    max(col("rating_score")).alias("max")
).show()

# year 字段清洗前后对比
print("--- 清洗前 year 统计 ---")
df.select(
    min(col("year")).alias("min_year"),
    max(col("year")).alias("max_year")
).show()
print("--- 清洗后 year 统计 ---")
df_clean.select(
    min(col("year")).alias("min_year"),
    max(col("year")).alias("max_year")
).show()

print(f"\n>>> 清洗完成! 清洗后数据: {df_clean.count()} 行 × {len(df_clean.columns)} 列")

# 保存清洗后的数据供 A-2 使用
OUTPUT_PATH = "/opt/spark/work/data/douban_movies_clean.parquet"
df_clean.write.mode("overwrite").parquet(OUTPUT_PATH)
print(f"清洗后数据已保存到: {OUTPUT_PATH}")

spark.stop()
