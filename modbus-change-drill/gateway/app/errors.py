"""API 业务错误：携带 HTTP 状态码，由 main 的异常处理器转成 JSONResponse。"""
from __future__ import annotations


class DrillError(Exception):
    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail
