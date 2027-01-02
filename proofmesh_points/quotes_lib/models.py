"""Quote identities, request validation and public response types."""

from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)

MAX_TARGETS = 200
LOCK_HOURS = 3
Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)]
TARGET_KEY_MAX_BYTES = 1100


def check_target_key(value: str) -> str:
    if len(value.encode("utf-8")) > TARGET_KEY_MAX_BYTES or "\x00" in value:
        raise ValueError("target_key is too long or contains a null character")
    return value


TargetKey = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=TARGET_KEY_MAX_BYTES),
    AfterValidator(check_target_key),
]
EntityId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]

INCENTIVE_BANNER = "🔥 动态悬赏已激活：浏览展示参考预估，确认认领后锁定 3h 悬赏，优先攻克带 HIGH_BOUNTY 标记的瓶颈节点可获多倍积分！"
REWARD_BADGES = {
    "HIGH_BOUNTY": "🔥 高倍攻坚悬赏 (3h锁价)",
    "BOOSTED": "⚡ 动态悬赏 (3h锁价)",
    "STANDARD": "3h 锁价悬赏",
}
PREVIEW_REWARD_BADGES = {
    "HIGH_BOUNTY": "🔥 高倍攻坚悬赏 (参考预估)",
    "BOOSTED": "⚡ 动态悬赏 (参考预估)",
    "STANDARD": "参考悬赏预估",
}
PUBLIC_HIGHLIGHTS = [
    {"badge": "STALLED_BOUNTY", "title": "硬骨头动态涨价悬赏",
     "summary": "优先攻坚长期卡壳、阻塞下游的高悬赏节点。"},
    {"badge": "PRICE_LOCK_3H", "title": "3 小时锁价",
     "summary": "浏览报价为实时参考预估，确认认领后按当前策略重算封顶并锁定 3 小时，锁价期内验证通过且符合结算条件时按报价计分。"},
    {"badge": "DECOMP_SHARE", "title": "高质量拆题与关键路径奖励",
     "summary": "通过高质量拆题和排除反证推进下游工作，获取关键路径奖励。"},
    {"badge": "VERIFIER_UPTIME", "title": "健康验证机每 30 分钟双份奖励",
     "summary": "保持 PMEV 零环境故障和超时拒单，参与 30% 待机保底及 70% 实干核验奖励。"},
    {"badge": "QUOTA_UNLOCK", "title": "高积分解锁更高并发租约配额",
     "summary": "累计积分提升可解锁更高的活跃节点并发配额。"},
]


def proof_key(task: str, node: str, *, decomposition: bool = False, supplied: str | None = None) -> str:
    """Keep simple durable keys unchanged. Frame colon-bearing IDs by UTF-8 byte length."""
    if any(not isinstance(part, str) or not part or len(part) > 512 or part.strip() != part
           for part in (task, node)):
        raise ValueError("Invalid task or node ID")
    prefix = "decomp" if decomposition else "node"
    legacy = f"{prefix}:{task}:{node}"
    key = f"{prefix}2:{len(task.encode())}:{task}{node}" if ":" in task or ":" in node else legacy
    # Hosts may still supply a concatenated label alongside both authoritative
    # IDs. Only the canonical key may reach the cache, quote tables or ledger.
    if supplied is not None and supplied not in (key, legacy):
        raise ValueError("Target key does not match IDs")
    return check_target_key(key)


def parse_proof_key(key: str) -> tuple[str, str]:
    prefix, _, body = key.partition(":")
    first, _, rest = body.partition(":")
    if prefix in {"node2", "decomp2"}:
        size = int(first)
        data = rest.encode()
        task, node = data[:size].decode(), data[size:].decode()
    else:
        task, node = first, rest
    if key != proof_key(task, node, decomposition=prefix in {"decomp", "decomp2"}):
        raise ValueError("Invalid or ambiguous proof key")
    return task, node


class QuoteTarget(BaseModel):
    model_config = ConfigDict(extra="allow", allow_inf_nan=False)

    target_type: Text = "proof_node"
    target_key: TargetKey
    task_id: EntityId | None = None
    node_id: EntityId | None = None
    difficulty: Literal["chore", "normal", "hard"] = "normal"
    stalled_hours: float = Field(default=0, ge=0)
    failed_attempts: int = Field(default=0, ge=0)
    blocked_descendants: int = Field(default=0, ge=0)
    parent_author: str | None = None
    worker_cores: int | None = Field(default=None, ge=1)
    estimated_healthy_workers: int = Field(default=1, ge=1)
    lease_confirmed: bool = False

    @model_validator(mode="after")
    def validate_identity(self):
        if self.target_type == "verifier_uptime_30m":
            if not self.target_key.startswith("uptime:"):
                raise ValueError("Invalid uptime key")
            return self
        decomposition = self.target_key.startswith(("decomp:", "decomp2:"))
        if self.target_type == "decomposition" and not decomposition:
            raise ValueError("Invalid decomposition key")
        if decomposition:
            self.target_type = "decomposition"
        if self.task_id is not None and self.node_id is not None:
            self.target_key = proof_key(
                self.task_id, self.node_id, decomposition=decomposition, supplied=self.target_key,
            )
        else:
            task, node = parse_proof_key(self.target_key)
            if self.task_id not in (None, task) or self.node_id not in (None, node):
                raise ValueError("Target key does not match IDs")
            self.task_id, self.node_id = task, node
        return self


class QuoteRequest(BaseModel):
    user_id: Text
    member_login: str = Field(default="", max_length=256)
    user_features: dict[str, Any] = Field(default_factory=dict)
    targets: list[QuoteTarget] = Field(min_length=1, max_length=MAX_TARGETS)


@dataclass(slots=True)
class PublicQuote:
    target_key: str
    quoted_score: float
    reward_tier: Literal["HIGH_BOUNTY", "BOOSTED", "STANDARD"]
    reward_badge: str
    quote_id: str
    locked_at: datetime
    expires_at: datetime
    cache_hit: bool
    score_hint: str | None = None


class QuoteResponse(BaseModel):
    """Batch quote response preserving the stable public schema.

    For homogeneous batches, ``policy_epoch`` is the epoch under which every
    returned quote was priced. For mixed batches spanning multiple policy
    epochs (for example, an existing locked quote alongside newly issued or
    newly promoted quotes), top-level ``policy_epoch`` reports the epoch of the
    returned quote with the most recent effective pricing timestamp
    (``leased_at or locked_at``); each quote's authoritative epoch remains
    persisted per row in ``pm_points.score_quotes`` for settlement and audit.
    When all requested targets were already consumed and omitted
    (``quotes == []``), ``policy_epoch`` reports the live policy epoch.
    """

    user_id: str
    policy_epoch: str = Field(
        description=(
            "Policy epoch of the returned quote with the most recent effective "
            "pricing timestamp (leased_at or locked_at) in this batch, or the "
            "live policy epoch when all requested targets were already consumed."
        ),
    )
    lock_window_hours: int = LOCK_HOURS
    incentive_banner: str = INCENTIVE_BANNER
    quotes: list[PublicQuote]


def public_quote(row: dict, *, cache_hit: bool) -> PublicQuote:
    estimated_uptime = row["policy_id"] == "verifier_slice_v1"
    badges = REWARD_BADGES if row.get("leased_at") is not None else PREVIEW_REWARD_BADGES
    return PublicQuote(
        target_key=row["target_key"], quoted_score=float(row["quoted_score"]),
        reward_tier=row["reward_tier"],
        reward_badge=("健康验证机待机奖励预估" if estimated_uptime
                      else badges[row["reward_tier"]]),
        quote_id=row["quote_id"], locked_at=row.get("leased_at") or row["locked_at"], expires_at=row["expires_at"],
        cache_hit=cache_hit,
        score_hint="estimated_per_30m_window" if estimated_uptime else None,
    )
