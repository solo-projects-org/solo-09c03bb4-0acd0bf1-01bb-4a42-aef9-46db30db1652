"""应用配置：路径均可由环境变量覆盖，方便容器挂载与测试。"""
import os

DATA_DIR = os.environ.get("NOISE_DATA_DIR", "/data")
DB_PATH = os.environ.get("NOISE_DB_PATH", os.path.join(DATA_DIR, "noise.sqlite3"))
PARQUET_DIR = os.environ.get("NOISE_PARQUET_DIR", os.path.join(DATA_DIR, "parquet"))

# 单批最大记录数，防止异常超大请求
MAX_BATCH_RECORDS = int(os.environ.get("NOISE_MAX_BATCH", "10000"))

# 故障注入开关：置 1 后提交事务在写 Parquet 后、提交 SQLite 前抛错，
# 用于自测“写入失败整批退回、照旧供数”。
FAULT_INJECT_AFTER_WRITE = os.environ.get("NOISE_FAULT_AFTER_WRITE", "0") == "1"

# 查询读租约的兜底有效期（秒）：进程异常退出遗留的租约到期后由 GC 清掉。
# 正常查询无论成功/报错都会在 finally 里立即释放。
PIN_TTL_SECONDS = int(os.environ.get("NOISE_PIN_TTL_SECONDS", "3600"))
