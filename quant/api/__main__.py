"""M1 数据中台启动入口。

用法:
    python -m quant.api                  # 默认 DEV 26001 端口
    python -m quant.api --port 9000      # 指定端口
    python -m quant.api --env prod       # 生产模式

等同于:
    uvicorn quant.api.app:app --host 0.0.0.0 --port 26001 --reload
"""

import argparse
import os
import uvicorn

from quant.shared.service_ports import service_port


def main():
    parser = argparse.ArgumentParser(description="XuanLingQuantDinger Data API")
    parser.add_argument("--host", default="0.0.0.0", help="监听地址")
    parser.add_argument("--port", type=int, default=None, help="监听端口")
    parser.add_argument("--env", choices=("dev", "prod"), default=os.getenv("QUANT_ENV", "dev"))
    parser.add_argument("--reload", action="store_true", default=True, help="热重载 (开发)")
    parser.add_argument("--no-reload", action="store_false", dest="reload", help="关闭热重载")
    args = parser.parse_args()
    os.environ["QUANT_ENV"] = args.env

    uvicorn.run(
        "quant.api.app:app",
        host=args.host,
        port=args.port or service_port("data", args.env),
        reload=args.reload,
    )


if __name__ == "__main__":
    main()
