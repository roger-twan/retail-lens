"""图状态定义：一次分析任务的上下文与中间产物。"""

from typing import Literal, TypedDict


class AnalysisState(TypedDict, total=False):
    question: str
    intent: Literal["metric", "analysis", "report", "other"]
    plan: list[str]
    evidence: list[dict]
    report_draft: str
    review_status: Literal["pending", "approved", "rejected"]
    error: str | None
