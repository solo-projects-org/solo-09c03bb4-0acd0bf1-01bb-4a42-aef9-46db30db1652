"""容器启动入口：python -m app.wsgi（也可用 gunicorn，见 requirements）。"""
from . import create_app

app = create_app()

if __name__ == "__main__":
    import os

    port = int(os.environ.get("PORT", "8000"))
    app.run(host="0.0.0.0", port=port)
