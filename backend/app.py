"""Flask Backend API — 云计算课设 Part 1"""
import os
import redis
from flask import Flask, jsonify

app = Flask(__name__)

# 从环境变量读取 Redis 配置
REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
REDIS_PORT = int(os.environ.get("REDIS_PORT", 6379))
REDIS_PASSWORD = os.environ.get("REDIS_PASSWORD", "")

# 连接 Redis（带重试）
def get_redis():
    kwargs = {"host": REDIS_HOST, "port": REDIS_PORT, "decode_responses": True}
    if REDIS_PASSWORD:
        kwargs["password"] = REDIS_PASSWORD
    try:
        return redis.Redis(**kwargs)
    except Exception:
        return None


@app.route("/api/ping")
def ping():
    """健康检查接口"""
    r = get_redis()
    redis_status = "connected" if r and r.ping() else "disconnected"
    return jsonify({
        "status": "ok",
        "redis": redis_status,
        "service": "backend-v1"
    })


@app.route("/api/counter")
def counter():
    """Redis 计数器示例 — 验证持久化"""
    r = get_redis()
    if r is None:
        return jsonify({"error": "Redis not available"}), 503
    count = r.incr("visit_count")
    return jsonify({"visit_count": count, "redis_host": REDIS_HOST})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)