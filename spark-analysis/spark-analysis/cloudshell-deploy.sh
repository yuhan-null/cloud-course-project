#!/bin/bash
# ============================================================
# 云计算课设 Spark 分析 — CloudShell 一键部署脚本
# 运行前: 将所有文件上传到 CloudShell 同一目录
# ============================================================
set -e

SWR_REGISTRY="swr.cn-north-4.myhuaweicloud.com"
SWR_ORG="mlt"
IMAGE_NAME="pyspark-analysis"
IMAGE_TAG="v1"
FULL_IMAGE="${SWR_REGISTRY}/${SWR_ORG}/${IMAGE_NAME}:${IMAGE_TAG}"

echo "============================================"
echo "  Spark 分析作业 — 构建与部署"
echo "============================================"

# Step 1: 构建 Docker 镜像
echo ""
echo "[Step 1] 构建 Docker 镜像..."
docker build -t ${IMAGE_NAME}:${IMAGE_TAG} .
echo "构建完成: ${IMAGE_NAME}:${IMAGE_TAG}"

# Step 2: 推送镜像到 SWR
echo ""
echo "[Step 2] 推送镜像到 SWR..."
docker tag ${IMAGE_NAME}:${IMAGE_TAG} ${FULL_IMAGE}
docker push ${FULL_IMAGE}
echo "推送完成: ${FULL_IMAGE}"

# Step 3: 部署 A-1 数据清洗
echo ""
echo "[Step 3] 提交 A-1 数据清洗作业..."
kubectl delete sparkapplication pyspark-a1-cleaning --ignore-not-found=true
kubectl apply -f sparkapplication-a1.yaml
echo "A-1 已提交! 监控: kubectl get pods -w | grep pyspark-a1"

# Step 4: 等待 A-1 完成后再部署 A-2
echo ""
echo "[等待] A-1 数据清洗完成 (Driver Pod Completed)..."
echo "可以手动执行 Step 4-5，或取消注释下面的等待逻辑"
# while true; do
#   STATUS=$(kubectl get pod -l spark-role=driver,sparkoperator.k8s.io/app-name=pyspark-a1-cleaning \
#     -o jsonpath='{.items[0].status.phase}' 2>/dev/null)
#   if [ "$STATUS" = "Succeeded" ] || [ "$STATUS" = "Completed" ]; then
#     echo "A-1 完成!"
#     break
#   fi
#   echo "  当前状态: $STATUS, 等待中..."
#   sleep 30
# done

# Step 5: 部署 A-2 Spark SQL 分析
echo ""
echo "[Step 4] 提交 A-2 Spark SQL 分析作业..."
kubectl delete sparkapplication pyspark-a2-sql --ignore-not-found=true
kubectl apply -f sparkapplication-a2.yaml
echo "A-2 已提交!"

# Step 6: 部署 A-3 性能对比
echo ""
echo "[Step 5] 提交 A-3 性能对比 (先 1 Executor)..."
kubectl delete sparkapplication pyspark-a3-perf-1 --ignore-not-found=true
kubectl apply -f sparkapplication-a3-1exec.yaml
echo "A-3 (1 Executor) 已提交!"

echo ""
echo "============================================"
echo "  部署完成! 监控命令:"
echo "  kubectl get pods -w"
echo "  kubectl get sparkapplications"
echo ""
echo "  查看 Driver 日志:"
echo "  kubectl logs <driver-pod-name>"
echo "============================================"
