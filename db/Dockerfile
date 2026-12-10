FROM python:3.12-slim
WORKDIR /app
COPY db_server.py /app/
ENV DB_PORT=5001 DB_PATH=/data/storage.db
# /data 由 docker-compose 命名卷持久化（挂原卷重启后已确认态与编号均保留）
RUN mkdir -p /data
VOLUME ["/data"]
EXPOSE 5001
# 仅标准库，无 pip 依赖，可离线构建与启动
CMD ["python3", "/app/db_server.py"]
