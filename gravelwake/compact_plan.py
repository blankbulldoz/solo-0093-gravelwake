from dataclasses import dataclass, field

DEFAULT_ROUND_LIMIT = 2


@dataclass(frozen=True, slots=True)
class RoundRecord:
    """One persisted maintenance round, captured for handover and audit."""

    round: int
    processed: tuple
    reused: str | None
    output: str | None
    drop_tombstones: bool

    def disk(self):
        return {"round": self.round, "processed": list(self.processed),
                "reused": self.reused, "output": self.output,
                "drop_tombstones": self.drop_tombstones}

    @classmethod
    def load(cls, raw):
        if not isinstance(raw, dict) or set(raw) != {
                "round", "processed", "reused", "output", "drop_tombstones"}:
            raise ValueError("归并轮次结构")
        number = raw["round"]
        processed = raw["processed"]
        reused, output = raw["reused"], raw["output"]
        drop = raw["drop_tombstones"]
        if type(number) is not int or number < 1:
            raise ValueError("归并轮次序号")
        if not isinstance(processed, list) or not 1 <= len(processed) <= DEFAULT_ROUND_LIMIT:
            raise ValueError("归并轮次处理段数")
        if any(not isinstance(name, str) for name in processed):
            raise ValueError("归并轮次段名")
        if reused is not None and not isinstance(reused, str):
            raise ValueError("归并中间段名")
        if output is not None and not isinstance(output, str):
            raise ValueError("归并输出段名")
        if type(drop) is not bool:
            raise ValueError("归并墓碑标记")
        return cls(number, tuple(processed), reused, output, drop)


@dataclass(frozen=True, slots=True)
class CompactPlan:
    """Durable progress of a window-by-window incremental compaction.

    The catalog's run list while a plan is active is always the current
    intermediate run (if any) followed by every still-pending original run.
    ``processed`` names the original runs already folded into the intermediate.
    """

    limit: int
    processed: tuple = ()
    intermediate: str | None = None
    rounds: tuple = field(default_factory=tuple)
    done: bool = False

    def disk(self):
        return {"limit": self.limit, "processed": list(self.processed),
                "intermediate": self.intermediate,
                "rounds": [item.disk() for item in self.rounds], "done": self.done}

    @classmethod
    def start(cls, limit):
        if type(limit) is not int or not 1 <= limit <= 256:
            raise ValueError("每轮归并段数")
        return cls(limit=limit)

    @classmethod
    def load(cls, raw):
        if not isinstance(raw, dict) or set(raw) != {
                "limit", "processed", "intermediate", "rounds", "done"}:
            raise ValueError("归并计划结构")
        limit = raw["limit"]
        processed = raw["processed"]
        intermediate = raw["intermediate"]
        rounds = raw["rounds"]
        done = raw["done"]
        if type(limit) is not int or not 1 <= limit <= 256:
            raise ValueError("归并计划每轮段数")
        if not isinstance(processed, list) or any(not isinstance(n, str) for n in processed):
            raise ValueError("归并计划已处理段")
        if len(set(processed)) != len(processed):
            raise ValueError("归并计划重复处理段")
        if intermediate is not None and not isinstance(intermediate, str):
            raise ValueError("归并计划中间段")
        if not isinstance(rounds, list):
            raise ValueError("归并计划轮次")
        loaded = tuple(RoundRecord.load(item) for item in rounds)
        if [item.round for item in loaded] != list(range(1, len(loaded) + 1)):
            raise ValueError("归并计划轮次不连续")
        if type(done) is not bool:
            raise ValueError("归并计划完成标记")
        plan = cls(limit, tuple(processed), intermediate, loaded, done)
        plan.check_invariants()
        return plan

    def check_invariants(self):
        seen = tuple(name for item in self.rounds for name in item.processed)
        if seen != self.processed:
            raise ValueError("归并计划进度与轮次不一致")
        if self.done:
            raise ValueError("已完成的归并计划不应持久化")
        if self.rounds and self.intermediate is None:
            raise ValueError("进行中的归并计划缺少中间段")
        if self.rounds and self.rounds[-1].output != self.intermediate:
            raise ValueError("归并计划中间段与最近轮次不符")

    def public(self):
        return {"limit": self.limit, "rounds": len(self.rounds),
                "processed_count": len(self.processed),
                "processed": list(self.processed),
                "intermediate": self.intermediate,
                "pending_at_least": 0, "done": self.done,
                "history": [item.disk() for item in self.rounds]}
