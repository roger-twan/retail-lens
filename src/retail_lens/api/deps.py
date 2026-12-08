"""共享依赖：数据库连接、当前用户、限流等，供各 router 复用。"""


def get_db():
    """TODO：从连接池取 PostgreSQL 连接（FastAPI Depends 使用）。"""
    raise NotImplementedError("数据库依赖尚未接入")
