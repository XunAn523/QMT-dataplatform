"""M0 账户中台独立微服务入口。

启动:
  uvicorn quant.auth_platform.entry:app --host 0.0.0.0 --port 26000 --reload
"""
import sys
from pathlib import Path

# 确保项目根目录在 sys.path，支持直接 python entry.py 启动
_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

import logging
import os

from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

# 加载 .env 文件
_ENV_PATH = Path(__file__).parent / "config" / ".env"
load_dotenv(_ENV_PATH, override=False)

from quant.auth_platform.runtime import require_secure_auth_secret
from quant.shared.service_ports import service_port

require_secure_auth_secret("M0 auth service")

from quant.auth_platform.routes import router as auth_router
from quant.auth_platform.health import router as health_router

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] %(levelname)s %(name)s: %(message)s'
)
logger = logging.getLogger(__name__)

# ── 应用实例 ──

app = FastAPI(
    title="XuanLingQuantDinger M0 账户中台",
    version="0.1.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(auth_router)
app.include_router(health_router)


# ── 验证异常处理（中文提示）──

@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    field_map = {"username": "用户名", "password": "密码", "body": "请求体"}
    errors = exc.errors()
    msg = "请求参数有误"
    if errors:
        err = errors[0]
        raw_msg = err.get("msg", "")
        loc = err.get("loc", [])
        field = field_map.get(loc[-1], loc[-1]) if loc else ""

        if "String should have at least" in raw_msg:
            msg = f"{field} 长度不足"
        elif "String should have at most" in raw_msg:
            msg = f"{field} 长度超出限制"
        elif "Field required" in raw_msg:
            msg = f"{field} 为必填项"
        elif "string does not match regex" in raw_msg:
            msg = f"{field} 格式不正确"
        elif "ensure this value has at least" in raw_msg:
            msg = f"{field} 长度不足"
        elif "ensure this value has at most" in raw_msg:
            msg = f"{field} 长度超出限制"
        else:
            msg = raw_msg.replace("Value error, ", "")

    return JSONResponse(status_code=422, content={"detail": msg})


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "quant.auth_platform.entry:app",
        host=os.getenv("APP_HOST", "0.0.0.0"),
        port=int(os.getenv("APP_PORT", service_port("auth"))),
        reload=True,
    )
