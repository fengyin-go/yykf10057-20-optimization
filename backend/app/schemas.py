"""通用接口契约；模块字段由领域服务持有，不再为每个模块复制一份模型类。"""
from __future__ import annotations

from typing import Any, Generic, TypeVar

from pydantic import BaseModel, Field

T = TypeVar("T")


class PageResult(BaseModel, Generic[T]):
    items: list[T]
    total: int
    page: int = 1
    size: int = 20


class ActionResult(BaseModel):
    ok: bool
    message: str
    entry: dict[str, Any] | None = None


class EntryPayload(BaseModel):
    values: dict[str, Any] = Field(default_factory=dict)
    remark: str | None = None


class ActionPayload(BaseModel):
    action: str
    remark: str | None = None


class PublishPayload(BaseModel):
    """校验报告发布请求。

    request_key 是发布幂等键：同一编号重复提交取回原回执，未完成的发布
    在原回执上继续。rule_results 可选；省略时按规则集重新执行，提供时按
    给定结果发布（替代发布可从有效执行结果发起）。
    """

    dataset_ref: str = Field(min_length=1)
    ruleset_id: int = Field(ge=1)
    request_key: str | None = None
    node: str = "pipeline-worker"
    rule_results: list[dict[str, Any]] | None = None
    replaces_receipt_ref: str | None = None
    original_report_ref: str | None = None
    original_task_ref: str | None = None


class RevokePayload(BaseModel):
    """用发布回执撤销原发布。"""

    receipt_ref: str = Field(min_length=1)
    remark: str | None = None
